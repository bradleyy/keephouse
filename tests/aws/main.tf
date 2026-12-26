# The throwaway cluster that run.sh tests kh on. Everything is in a network of its own and has the tag keephouse-test.

terraform {
  required_version = ">= 1.8"
  required_providers {
    archive = { source = "hashicorp/archive", version = "2.8.1" }
    aws     = { source = "hashicorp/aws", version = "6.75.0" }
    random  = { source = "hashicorp/random", version = "~> 3.7" }
  }
}

variable "run" {
  description = "Id of the run. It is also the name of the cluster."
  type        = string
}
variable "account" { type = string }
variable "region" { type = string }
variable "deadline" {
  description = "When AWS destroys the machines by itself, in seconds since 1970."
  type        = number
}
variable "nodes" {
  description = "NAME,SHARD or NAME,SHARD,KEEPER_ID, with a space between two."
  type        = string
}
variable "docs" {
  description = "Folder with iam.md and backups.md, whose policies are used here."
  type        = string
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account]
  default_tags { tags = local.mine }
}

locals {
  mine   = { "keephouse-test" = var.run }
  ours   = merge(local.mine, { "keephouse:cluster" = var.run })
  domain = "${var.run}.internal"
  nodes = { for i, node in [for text in split(" ", var.nodes) : split(",", text)] : node[0] => {
    shard   = node[1]
    keeper  = try(node[2], null)
    address = cidrhost(aws_subnet.nodes.cidr_block, 11 + i)
    # One shard on each of the two systems that kh supports.
    image = node[1] == "1" ? data.aws_ssm_parameter.ubuntu : data.aws_ssm_parameter.amazon
  } }

  # The policies exactly as the documentation shows them, by the name of their first statement.
  documented = { for block in flatten([
    for page in ["iam.md", "backups.md"] : regexall("(?s)```json\n(.*?)```", file("${var.docs}/${page}"))
  ]) : jsondecode(block).Statement[0].Sid => block }
  words = {
    REGION    = var.region
    ACCOUNT   = var.account
    CLUSTER   = var.run
    SUBNET_ID = aws_subnet.nodes.id
    SG_ID     = aws_security_group.nodes.id
    NODE_ROLE = "${var.run}-node"
    ZONE_ID   = aws_route53_zone.names.zone_id
    BUCKET    = aws_s3_bucket.backups.bucket
    PATH      = "backups"
  }
  # Every word is one of the keys above, or stays.
  policies = { for name, text in local.documented : name => join("", [
    for part in flatten(regexall("([A-Z_]+)|([^A-Z_]+)", text)) : lookup(local.words, part, part) if part != null
  ]) }
  attached = merge(
    { for name in ["FindNodes", "ReadTargets", "ReadWhatToCopy", "FindTheZone", "ReadTheParameter"] : name => "operator" },
    { for name in ["TakeCommands", "ListBackups"] : name => "node" },
  )
}

# The network

data "aws_ec2_instance_type_offerings" "node" {
  location_type = "availability-zone"
  filter {
    name   = "instance-type"
    values = ["m8g.medium"]
  }
}

resource "aws_vpc" "test" {
  cidr_block           = "10.77.0.0/24"
  enable_dns_hostnames = true
  tags                 = { Name = var.run }
}

resource "aws_internet_gateway" "test" {
  vpc_id = aws_vpc.test.id
}

resource "aws_subnet" "nodes" {
  vpc_id                  = aws_vpc.test.id
  cidr_block              = aws_vpc.test.cidr_block
  availability_zone       = sort(data.aws_ec2_instance_type_offerings.node.locations)[0]
  map_public_ip_on_launch = true
}

resource "aws_route_table" "test" {
  vpc_id = aws_vpc.test.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.test.id
  }
}

resource "aws_route_table_association" "nodes" {
  subnet_id      = aws_subnet.nodes.id
  route_table_id = aws_route_table.test.id
}

# Nothing from outside gets in. kh works through Systems Manager.
resource "aws_security_group" "nodes" {
  name        = var.run
  description = "Nodes of a test of keephouse"
  vpc_id      = aws_vpc.test.id
  ingress {
    protocol    = "tcp"
    from_port   = 0
    to_port     = 65535
    cidr_blocks = [aws_vpc.test.cidr_block]
  }
  egress {
    protocol    = "-1"
    from_port   = 0
    to_port     = 0
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_route53_zone" "names" {
  name          = local.domain
  force_destroy = true
  vpc { vpc_id = aws_vpc.test.id }
}

resource "aws_route53_record" "node" {
  for_each = local.nodes
  zone_id  = aws_route53_zone.names.zone_id
  name     = "${each.key}.${local.domain}"
  type     = "A"
  ttl      = 60
  records  = [each.value.address]
}

# Secrets and backups

resource "random_password" "secret" {
  for_each = toset(["interserver-password", "cluster-secret", "operator-password"])
  length   = 32
  special  = false
}

resource "aws_ssm_parameter" "secret" {
  for_each = random_password.secret
  name     = "/clickhouse/${var.run}/${each.key}"
  type     = "SecureString"
  value    = each.value.result
}

resource "aws_s3_bucket" "backups" {
  bucket        = var.run
  force_destroy = true
}

# Roles

resource "aws_iam_role" "test" {
  for_each = {
    node     = { Service = "ec2.amazonaws.com" }
    client   = { Service = "ec2.amazonaws.com" }
    operator = { AWS = "arn:aws:iam::${var.account}:root" }
    expire   = { Service = "lambda.amazonaws.com" }
  }
  name = "${var.run}-${each.key}"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = each.value }]
  })
}

resource "aws_iam_role_policy" "documented" {
  for_each = local.attached
  name     = each.key
  role     = aws_iam_role.test[each.value].name
  policy   = local.policies[each.key]
}

resource "aws_iam_role_policy" "client" {
  role   = aws_iam_role.test["client"].name
  policy = local.policies["TakeCommands"]
}

resource "aws_iam_instance_profile" "test" {
  for_each = toset(["node", "client"])
  name     = aws_iam_role.test[each.key].name
  role     = aws_iam_role.test[each.key].name
}

# Machines

data "aws_ssm_parameter" "ubuntu" {
  name = "/aws/service/canonical/ubuntu/server/24.04/stable/current/arm64/hvm/ebs-gp3/ami-id"
}

data "aws_ssm_parameter" "amazon" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
}

resource "aws_instance" "node" {
  for_each               = local.nodes
  ami                    = each.value.image.insecure_value
  instance_type          = "m8g.medium"
  subnet_id              = aws_subnet.nodes.id
  private_ip             = each.value.address
  vpc_security_group_ids = [aws_security_group.nodes.id]
  iam_instance_profile   = aws_iam_instance_profile.test["node"].name
  user_data              = file("${path.module}/user-data/${each.key}.${local.domain}")
  metadata_options { http_tokens = "required" }
  root_block_device {
    volume_type = "gp3"
    volume_size = 16
    encrypted   = true
    tags        = merge(local.ours, { "keephouse:disk" = "other" })
  }
  ebs_block_device {
    device_name           = "/dev/sdf"
    volume_type           = "gp3"
    volume_size           = 20
    encrypted             = true
    delete_on_termination = false
    tags                  = merge(local.ours, { "keephouse:disk" = "data" })
  }
  tags = merge(local.ours, {
    "Name"              = each.key
    "keephouse:roles"   = each.value.keeper == null ? "server" : "server+keeper"
    "keephouse:shard"   = each.value.shard
    "keephouse:replica" = each.key
    "keephouse:host"    = "${each.key}.${local.domain}"
  }, each.value.keeper == null ? {} : { "keephouse:keeper-id" = each.value.keeper })
  # From the first boot on, a node needs its name, its secrets and a way out. What ends the run comes before all that costs.
  depends_on = [
    aws_iam_role_policy.documented, aws_route53_record.node, aws_route_table_association.nodes, aws_ssm_parameter.secret,
    aws_cloudwatch_event_target.expire, aws_lambda_permission.expire
  ]
}

# Writes rows through the load balancer, from outside of the cluster.
resource "aws_instance" "client" {
  ami                    = data.aws_ssm_parameter.ubuntu.insecure_value
  instance_type          = "t4g.nano"
  subnet_id              = aws_subnet.nodes.id
  vpc_security_group_ids = [aws_security_group.nodes.id]
  iam_instance_profile   = aws_iam_instance_profile.test["client"].name
  metadata_options { http_tokens = "required" }
  root_block_device {
    volume_type = "gp3"
    volume_size = 8
    encrypted   = true
    tags        = local.mine
  }
  tags = { Name = "${var.run}-client" }
  depends_on = [
    aws_iam_role_policy.client, aws_route_table_association.nodes, aws_cloudwatch_event_target.expire,
    aws_lambda_permission.expire
  ]
}

resource "aws_lb" "clients" {
  name               = var.run
  internal           = true
  load_balancer_type = "network"
  subnets            = [aws_subnet.nodes.id]
  depends_on         = [aws_cloudwatch_event_target.expire, aws_lambda_permission.expire]
}

resource "aws_lb_target_group" "http" {
  name                 = var.run
  port                 = 8123
  protocol             = "TCP"
  vpc_id               = aws_vpc.test.id
  deregistration_delay = 60
  health_check {
    protocol = "HTTP"
    path     = "/ping"
    interval = 10
  }
  tags = local.ours
}

resource "aws_lb_listener" "http" {
  load_balancer_arn = aws_lb.clients.arn
  port              = 8123
  protocol          = "TCP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.http.arn
  }
}

resource "aws_lb_target_group_attachment" "node" {
  for_each         = aws_instance.node
  target_group_arn = aws_lb_target_group.http.arn
  target_id        = each.value.id
  port             = 8123
}

# What ends the run when nobody else does

data "archive_file" "expire" {
  type        = "zip"
  source_file = "${path.module}/expire.py"
  output_path = "${path.module}/expire.zip"
}

resource "aws_cloudwatch_log_group" "expire" {
  name              = "/aws/lambda/${var.run}"
  retention_in_days = 1
}

resource "aws_iam_role_policy" "expire" {
  role = aws_iam_role.test["expire"].name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["ec2:DescribeInstances", "ec2:DescribeVolumes", "elasticloadbalancing:DescribeLoadBalancers"]
        Resource = "*"
      },
      {
        Effect = "Allow"
        Action = [
          "ec2:DeleteVolume", "ec2:ModifyInstanceAttribute", "ec2:TerminateInstances",
          "elasticloadbalancing:DeleteLoadBalancer"
        ]
        Resource  = "*"
        Condition = { StringEquals = { "aws:ResourceTag/keephouse-test" = var.run } }
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "${aws_cloudwatch_log_group.expire.arn}:*"
      },
    ]
  })
}

resource "aws_lambda_function" "expire" {
  function_name    = var.run
  role             = aws_iam_role.test["expire"].arn
  runtime          = "python3.13"
  architectures    = ["arm64"]
  handler          = "expire.handler"
  filename         = data.archive_file.expire.output_path
  source_code_hash = data.archive_file.expire.output_base64sha256
  timeout          = 120
  environment { variables = { RUN = var.run, DEADLINE = var.deadline } }
  depends_on = [aws_cloudwatch_log_group.expire, aws_iam_role_policy.expire]
}

resource "aws_cloudwatch_event_rule" "expire" {
  name                = var.run
  schedule_expression = "rate(15 minutes)"
}

resource "aws_cloudwatch_event_target" "expire" {
  rule = aws_cloudwatch_event_rule.expire.name
  arn  = aws_lambda_function.expire.arn
}

resource "aws_lambda_permission" "expire" {
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.expire.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.expire.arn
}

output "client" { value = aws_instance.client.id }
output "address" { value = aws_lb.clients.dns_name }
