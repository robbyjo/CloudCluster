"""In-memory AWS CLI lifecycle tests. No AWS profile or network is used."""
from contextlib import closing
from copy import deepcopy
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from cloudcluster import cli, fleet, maintenance
from cloudcluster.cloud_aws import AWS
from cloudcluster.queue import Queue


EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
CONFIG = json.loads((EXAMPLES / "aws-capacity.json").read_text())
OFFER = CONFIG["offers"][0]
NAME = CONFIG["prefix"] + "-worker"
INSTANCE = "i-1234567890abcdef0"
BOOT = "vol-1234567890abcdef0"
ACCOUNT = CONFIG["project"]
ZONE = CONFIG["zone"]
ROOT = "/dev/xvda"


class EC2(unittest.TestCase):
    def setUp(self):
        self.calls = []
        self.aws = AWS(CONFIG | dict(allow_changes=True), run=self.cli)
        self.account = ACCOUNT
        self.protected = False
        self.vm = self.disk = None
        self.wait_error = None
        self.subnet = dict(SubnetId=CONFIG["subnet_id"], AvailabilityZone=ZONE, OwnerId=ACCOUNT,
                           VpcId="vpc-12345678", State="available", MapPublicIpOnLaunch=False)
        self.ami = dict(ImageId=OFFER["image"], OwnerId=ACCOUNT, Public=False, RootDeviceType="ebs",
                        State="available", Architecture="x86_64", RootDeviceName=ROOT,
                        BlockDeviceMappings=[dict(DeviceName=ROOT, Ebs=dict(VolumeSize=12))])
        self.shape = dict(InstanceType=OFFER["machine_type"], InstanceStorageSupported=False,
                          ProcessorInfo=dict(SupportedArchitectures=["x86_64"]))

    def launch(self, disposable=False):
        return self.aws.create_worker(NAME, OFFER["machine_type"], OFFER["image"], 32,
                                      disposable_boot=disposable)

    def retire(self, **options):
        kwargs = dict(drained=True, expected_boot_id=BOOT) | options
        return self.aws.remove_worker(NAME, INSTANCE, **kwargs)

    def writes(self):
        return [cmd[2] for cmd in self.calls if cmd[2] in (
            "run-instances", "terminate-instances", "delete-volume")]

    def cli(self, args, **kwargs):
        def value(option):
            return args[args.index(option) + 1]

        self.assertTrue(kwargs["check"])
        self.assertFalse(kwargs.get("shell"))
        self.assertEqual(value("--region"), CONFIG["region"])
        self.assertEqual(value("--output"), "json")
        self.assertIn("--no-cli-pager", args)
        self.assertNotIn("--no-paginate", args)
        self.calls.append(args)
        op = args[2]
        self.assertEqual(args[:2], ["aws", "sts" if op == "get-caller-identity" else "ec2"])
        match op:
            case "get-caller-identity":
                answer = dict(Account=self.account)
            case "describe-subnets":
                self.assertEqual(value("--subnet-ids"), CONFIG["subnet_id"])
                answer = dict(Subnets=[self.subnet])
            case "describe-security-groups":
                self.assertEqual(value("--group-ids"), CONFIG["security_group_ids"][0])
                answer = dict(SecurityGroups=[dict(VpcId="vpc-12345678", OwnerId=ACCOUNT,
                                                   GroupId=CONFIG["security_group_ids"][0])])
            case "describe-instance-types":
                self.assertEqual(value("--instance-types"), OFFER["machine_type"])
                answer = dict(InstanceTypes=[self.shape])
            case "describe-images":
                self.assertEqual(value("--owners"), "self")
                self.assertEqual(value("--image-ids"), OFFER["image"])
                answer = dict(Images=[self.ami])
            case "describe-instances":
                if "--instance-ids" in args:
                    self.assertEqual(value("--instance-ids"), INSTANCE)
                else:
                    self.assertIn("--filters", args)
                rows = [] if not self.vm else [dict(OwnerId=ACCOUNT, Instances=[self.vm])]
                answer = dict(Reservations=rows)
            case "describe-volumes":
                if "--volume-ids" in args:
                    self.assertEqual(value("--volume-ids"), BOOT)
                else:
                    self.assertIn("--filters", args)
                answer = dict(Volumes=[self.disk] if self.disk else [])
            case "describe-instance-attribute":
                self.assertEqual(value("--attribute"), "disableApiTermination")
                self.assertEqual(value("--instance-id"), INSTANCE)
                answer = dict(InstanceId=INSTANCE, DisableApiTermination=dict(Value=self.protected))
            case "run-instances":
                tags = {r["ResourceType"]: r["Tags"] for r in json.loads(value("--tag-specifications"))}
                drive, = json.loads(value("--block-device-mappings"))
                options = dict(s.split("=") for s in value("--metadata-options").split(","))
                options["HttpPutResponseHopLimit"] = int(options["HttpPutResponseHopLimit"])
                self.vm = dict(InstanceId=INSTANCE, InstanceType=value("--instance-type"), ImageId=value("--image-id"),
                               Placement=dict(AvailabilityZone=ZONE), SubnetId=value("--subnet-id"),
                               NetworkInterfaces=[dict()], SecurityGroups=[dict(GroupId=value("--security-group-ids"))],
                               Tags=tags["instance"], ClientToken=value("--client-token"), RootDeviceType="ebs",
                               MetadataOptions=options,
                               RootDeviceName=ROOT, State=dict(Name="pending"), BlockDeviceMappings=[
                                   dict(DeviceName=drive["DeviceName"], Ebs=dict(
                                       Status="attached", VolumeId=BOOT,
                                       DeleteOnTermination=drive["Ebs"]["DeleteOnTermination"]))])
                self.disk = dict(VolumeId=BOOT, AvailabilityZone=ZONE, Tags=tags["volume"],
                                 VolumeType=drive["Ebs"]["VolumeType"], Size=drive["Ebs"]["VolumeSize"],
                                 Iops=drive["Ebs"]["Iops"], Throughput=drive["Ebs"]["Throughput"],
                                 Encrypted=drive["Ebs"]["Encrypted"], State="in-use",
                                 Attachments=[dict(InstanceId=INSTANCE, State="attached", DeleteOnTermination=False)])
                answer = dict(OwnerId=ACCOUNT, Instances=[self.vm])
            case "terminate-instances":
                self.assertEqual(value("--instance-ids"), INSTANCE)
                self.assertNotIn("--force", args)
                answer = dict(TerminatingInstances=[dict(InstanceId=INSTANCE, CurrentState=dict(Name="shutting-down"))])
            case "delete-volume":
                self.assertEqual(value("--volume-id"), BOOT)
                self.assertEqual(self.disk["Attachments"], [])
                self.disk = None
                answer = None
            case "wait":
                if self.wait_error == args[3]:
                    raise subprocess.TimeoutExpired(args, 720)
                if args[3].startswith("instance-"):
                    self.assertEqual(value("--instance-ids"), INSTANCE)
                    self.vm["State"]["Name"] = args[3].removeprefix("instance-")
                else:
                    self.assertEqual(value("--volume-ids"), BOOT)
                    if args[3] == "volume-available":
                        self.disk.update(State="available", Attachments=[])
                answer = None
            case _:
                self.fail(f"Unexpected AWS operation {op}")
        return subprocess.CompletedProcess(args, 0, json.dumps(answer) if answer else "")

    def test_example_is_opt_in_and_rejects_unsupported_options(self):
        default = AWS(CONFIG, run=self.cli)
        default.validate_offer(OFFER)
        with self.assertRaises(ValueError):
            default.create_worker(NAME, OFFER["machine_type"], OFFER["image"], 32)
        for invalid in ({"zone": "us-west-2a"}, {"project": "not-an-account"},
                        {"security_group_ids": []}, {"idle_action": "stop"}, {"prefix": "--bad"}):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                AWS(CONFIG | invalid, run=self.cli)
        for invalid in ({"spot": True}, {"image": "ami-bad"}, {"disposable_boot": "yes"},
                        {"machine_type": "--flag"}, {"user_data": "ignored"}, {"boot_gb": 0}):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                default.validate_offer(OFFER | invalid)
        self.assertEqual(self.calls, [])

    def test_coordinator_preview_spawn_join_and_drain_with_retained_boot_budget(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        q = self.enterContext(closing(Queue(root, create=True)))
        q.set_hold("")
        profile = root / "aws.json"
        self.enterContext(patch("subprocess.run", side_effect=self.cli))
        self.enterContext(patch.object(maintenance, "boot_id", return_value="1" * 32))
        def command(*args):
            return cli.run(cli.arguments(["--state", str(root), "cloud", "--config", str(profile), *args]))

        profile.write_text(json.dumps(CONFIG))
        snapshot = ("--inventory", str(EXAMPLES / "empty-inventory.json"))
        self.assertEqual(command(*snapshot, "plan")["provider"], "aws")
        self.assertEqual(command(*snapshot, "spawn", "--offer", "small")["action"], "add-node")
        with self.assertRaisesRegex(ValueError, "disabled"):
            command("spawn", "--execute")
        self.assertEqual(self.calls, [])

        profile.write_text(json.dumps(CONFIG | dict(allow_changes=True)))
        spawn = ("spawn", "--offer", "small", "--key", "demo-001", "--execute")
        worker = command(*spawn)["result"]["name"]
        self.assertTrue(command(*spawn)["duplicate"])
        self.assertEqual(fleet.binding(q, worker)["state"], "JOINING")
        q.poll(worker, "a" * 32, 10000, dict(boot="2" * 32, hook=False, version="demo",
                                          instance_id=INSTANCE, pending=0))
        self.assertEqual(fleet.binding(q, worker)["state"], "ACTIVE")
        self.assertEqual(command("plan")["current_hourly_usd"], OFFER["hourly_usd"])
        q.set_hold("operator drain", worker)
        command("remove-node", "--node", worker, "--instance-id", INSTANCE, "--execute")
        self.assertEqual(fleet.binding(q, worker)["state"], "RETIRED")
        plan = command("plan")
        self.assertEqual((plan["managed_count"], plan["storage_gb"], plan["storage_monthly_usd"]), (0, 32, 3.2))
        self.assertEqual(self.writes(), ["run-instances", "terminate-instances"])

    def test_launch_and_retire_preserves_detached_boot_inventory(self):
        vm = self.launch()
        cmd, = [c for c in self.calls if c[2] == "run-instances"]
        self.assertIn("--no-associate-public-ip-address", cmd)
        self.assertNotIn("--iam-instance-profile", cmd)
        self.assertEqual(cmd[cmd.index("--count")+1], "1")
        self.assertEqual(cmd[cmd.index("--placement")+1], "AvailabilityZone=" + ZONE)
        self.assertEqual(len(self.vm["ClientToken"]), 64)
        self.assertEqual(self.vm["MetadataOptions"]["HttpTokens"], "required")
        self.assertEqual([vm], self.aws.inventory()["workers"])
        self.assertEqual((vm["instance_id"], vm["boot_id"], vm["boot_gb"]), (INSTANCE, BOOT, 32))
        self.assertEqual(self.retire()["boot_deleted"], False)
        report = self.aws.inventory()
        self.assertEqual(report["workers"], [])
        orphan, = report["disks"]
        self.assertEqual((orphan["disk_id"], orphan["workers"], orphan["disk_type"]), (BOOT, [], "gp3"))
        self.assertEqual(self.writes(), ["run-instances", "terminate-instances"])
        self.assertEqual([c[3] for c in self.calls if c[2] == "wait"],
                         ["instance-running", "instance-terminated", "volume-available"])
        with self.assertRaisesRegex(ValueError, "name in use"):
            self.launch()

    def test_explicit_delete_of_disposable_boot_waits_for_termination_and_detach(self):
        self.launch(disposable=True)
        result = self.retire(delete_boot=True)
        self.assertTrue(result["boot_deleted"])
        self.assertEqual(self.writes(), ["run-instances", "terminate-instances", "delete-volume"])
        self.assertEqual([c[3] for c in self.calls if c[2] == "wait"],
                         ["instance-running", "instance-terminated", "volume-available", "volume-deleted"])
        self.assertEqual(self.aws.inventory(), dict(workers=[], disks=[]))

    def test_disposable_alone_does_not_delete(self):
        self.launch(disposable=True)
        self.assertFalse(self.retire()["boot_deleted"])
        self.assertEqual(self.writes(), ["run-instances", "terminate-instances"])
        self.assertEqual(self.aws.inventory()["disks"][0]["disk_id"], BOOT)

    def test_retagging_cannot_turn_a_retained_boot_into_a_disposable_one(self):
        self.launch()
        for row in (self.vm, self.disk):
            for tag in row["Tags"]:
                if tag["Key"] == "ccq_disposable":
                    tag["Value"] = "yes"
        with self.assertRaisesRegex(ValueError, "launch token"):
            self.retire(delete_boot=True)
        self.assertEqual(self.writes(), ["run-instances"])

    def test_rejects_drift_before_launch(self):
        for record, changes in [(self.ami, dict(Public=True)), (self.ami, dict(OwnerId="111111111111")),
                                (self.ami, dict(BlockDeviceMappings=self.ami["BlockDeviceMappings"] * 2)),
                                (self.shape, dict(InstanceStorageSupported=True)),
                                (self.subnet, dict(AvailabilityZone="us-east-1b")),
                                (self.subnet, dict(MapPublicIpOnLaunch=True))]:
            with self.subTest(changes=changes), patch.dict(record, changes), self.assertRaises(ValueError):
                self.launch()
        self.account = "999999999999"
        with self.assertRaisesRegex(ValueError, "account"):
            self.launch()
        self.assertEqual(self.writes(), [])

    def test_rejects_ambiguous_or_unsafe_boot_and_worker_deletion(self):
        self.launch()
        for opts in (dict(drained=False), dict(expected_boot_id="vol-99999999"), dict(delete_boot=True)):
            with self.subTest(opts=opts), self.assertRaises(ValueError):
                self.retire(**opts)
        self.protected = True
        with self.assertRaisesRegex(ValueError, "Protected"):
            self.retire()
        self.protected = False
        extra = deepcopy(self.vm["BlockDeviceMappings"])
        extra.append(dict(DeviceName="/dev/xvdb"))
        for record, changes in [(self.vm, dict(BlockDeviceMappings=extra)), (self.vm, dict(Tags=[])),
                                (self.vm, dict(InstanceId="i-99999999")), (self.vm, dict(ClientToken="wrong")),
                                (self.vm, dict(PublicIpAddress="192.0.2.1")), (self.vm, dict(InstanceLifecycle="spot")),
                                (self.vm["MetadataOptions"], dict(HttpPutResponseHopLimit=2)),
                                (self.vm["BlockDeviceMappings"][0]["Ebs"], dict(DeleteOnTermination=True)),
                                (self.disk, dict(AvailabilityZone="us-east-1b")), (self.disk, dict(Tags=[])),
                                (self.disk, dict(Throughput=500)), (self.disk, dict(Iops=4000)),
                                (self.disk["Attachments"][0], dict(InstanceId="i-00000000")),
                                (self.disk, dict(VolumeId="vol-99999999"))]:
            with self.subTest(changes=changes), patch.dict(record, changes), self.assertRaises(ValueError):
                self.retire()
        self.assertEqual(self.writes(), ["run-instances"])

    def test_failed_wait_does_not_retry_or_issue_delete(self):
        self.launch(disposable=True)
        self.wait_error = "volume-available"
        with self.assertRaisesRegex(RuntimeError, "Check inventory"):
            self.retire(delete_boot=True)
        self.assertEqual(self.writes(), ["run-instances", "terminate-instances"])

    def test_detached_disk_id_rechecked_before_delete(self):
        self.launch(disposable=True)
        def change_disk(*args, **kwargs):
            reply = self.cli(*args, **kwargs)
            if args[0][2:4] == ["wait", "volume-available"]:
                self.disk["VolumeId"] = "vol-99999999"
            return reply
        self.aws._run = change_disk
        with self.assertRaisesRegex(ValueError, "volume ID"):
            self.retire(delete_boot=True)
        self.assertEqual(self.writes(), ["run-instances", "terminate-instances"])
