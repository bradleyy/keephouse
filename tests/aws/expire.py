"""The end of a run whose computer went away. AWS runs this every 15 minutes.

After the deadline it destroys the machines, the disks and the load balancer of the run: what costs money by the hour.
Before the deadline it only asks AWS whether it would be allowed to.
"""

import os
import time

import boto3
from botocore.exceptions import ClientError

RUN = os.environ["RUN"]


def handler(_event, _context):
    over = time.time() > float(os.environ["DEADLINE"])
    ec2 = boto3.client("ec2")
    mine = {"Name": "tag:keephouse-test", "Values": [RUN]}

    def change(call, **what):
        try:
            call(DryRun=not over, **what)
        except ClientError as error:
            if error.response["Error"]["Code"] != "DryRunOperation":
                raise

    alive = {"Name": "instance-state-name", "Values": ["pending", "running", "stopping", "stopped"]}
    pages = ec2.get_paginator("describe_instances").paginate(Filters=[mine, alive])
    machines = [m["InstanceId"] for page in pages for r in page["Reservations"] for m in r["Instances"]]
    for machine in machines:
        change(ec2.modify_instance_attribute, InstanceId=machine, DisableApiStop={"Value": False})
        change(ec2.modify_instance_attribute, InstanceId=machine, DisableApiTermination={"Value": False})
        change(ec2.terminate_instances, InstanceIds=[machine])

    # Data disks outlive their machines, so they go in the next round.
    pages = ec2.get_paginator("describe_volumes").paginate(Filters=[mine])
    disks = [disk for page in pages for disk in page["Volumes"]]
    for disk in disks:
        if disk["State"] == "available" or not over:
            change(ec2.delete_volume, VolumeId=disk["VolumeId"])

    if over:
        elb = boto3.client("elbv2")
        for balancer in elb.describe_load_balancers()["LoadBalancers"]:
            if balancer["LoadBalancerName"] == RUN:
                elb.delete_load_balancer(LoadBalancerArn=balancer["LoadBalancerArn"])
    return {"over": over, "machines": len(machines), "disks": len(disks)}
