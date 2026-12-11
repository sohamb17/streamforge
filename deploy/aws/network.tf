# One VPC, one public subnet per availability zone. Public subnets with an
# internet gateway instead of private subnets with a NAT gateway: a NAT
# gateway costs about $33 a month before traffic, which would eat the free
# credits. Security groups keep everything but your IP out.

data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  azs = slice(data.aws_availability_zones.available.names, 0, 3)
}

resource "aws_vpc" "main" {
  cidr_block           = "10.42.0.0/16"
  enable_dns_hostnames = true
  tags                 = { Name = "streamforge" }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
}

resource "aws_subnet" "zone" {
  count                   = 3
  vpc_id                  = aws_vpc.main.id
  availability_zone       = local.azs[count.index]
  cidr_block              = cidrsubnet(aws_vpc.main.cidr_block, 8, count.index)
  map_public_ip_on_launch = true
  tags                    = { Name = "streamforge-${local.azs[count.index]}" }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }
}

resource "aws_route_table_association" "zone" {
  count          = 3
  subnet_id      = aws_subnet.zone[count.index].id
  route_table_id = aws_route_table.public.id
}

# Normal traffic: the subnets use an explicit allow-all NACL (security groups
# do the filtering). zone-outage.sh swaps one zone's subnet onto the blackhole
# NACL below, which has no allow rules, so every packet in or out of that
# zone is dropped at once, including established gRPC streams. Security group
# edits would not do that: AWS keeps already-tracked connections alive.
resource "aws_network_acl" "open" {
  vpc_id     = aws_vpc.main.id
  subnet_ids = aws_subnet.zone[*].id
  ingress {
    rule_no    = 100
    protocol   = "-1"
    action     = "allow"
    cidr_block = "0.0.0.0/0"
    from_port  = 0
    to_port    = 0
  }
  egress {
    rule_no    = 100
    protocol   = "-1"
    action     = "allow"
    cidr_block = "0.0.0.0/0"
    from_port  = 0
    to_port    = 0
  }
  tags = { Name = "streamforge-open" }
}

resource "aws_network_acl" "blackhole" {
  vpc_id = aws_vpc.main.id
  tags   = { Name = "streamforge-zone-outage" }
}

resource "aws_security_group" "cluster" {
  name        = "streamforge-cluster"
  description = "StreamForge nodes: all traffic between members, SSH and UIs from the admin IP"
  vpc_id      = aws_vpc.main.id
}

resource "aws_vpc_security_group_ingress_rule" "intra" {
  security_group_id            = aws_security_group.cluster.id
  referenced_security_group_id = aws_security_group.cluster.id
  ip_protocol                  = "-1"
  description                  = "Raft, Kafka, Postgres, Redis, metrics between members"
}

resource "aws_vpc_security_group_ingress_rule" "admin" {
  for_each          = { ssh = 22, dashboard = 8080, grafana = 3000, featureservice = 50051 }
  security_group_id = aws_security_group.cluster.id
  cidr_ipv4         = var.admin_cidr
  ip_protocol       = "tcp"
  from_port         = each.value
  to_port           = each.value
  description       = each.key
}

resource "aws_vpc_security_group_egress_rule" "all" {
  security_group_id = aws_security_group.cluster.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}
