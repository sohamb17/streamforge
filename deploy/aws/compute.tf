# Five Raft nodes spread 2/2/1 across three availability zones, so losing any
# one zone leaves at least three nodes: a majority. A sixth instance in the
# third zone runs everything else (Kafka, Postgres, Redis, stream workers,
# FeatureService) and the measurement tools. zone-outage.sh cuts zone 0 or 1,
# never the services zone.

data "aws_ssm_parameter" "al2023_arm64" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
}

locals {
  store_zone   = [0, 1, 2, 0, 1] # node i+1 lives in zone store_zone[i]
  store_ips    = [for i in range(5) : cidrhost(aws_subnet.zone[local.store_zone[i]].cidr_block, 10 + i)]
  peers        = join(",", [for i in range(5) : "${i + 1}=${local.store_ips[i]}:7000"])
  services_az  = 2
  services_ip  = cidrhost(aws_subnet.zone[local.services_az].cidr_block, 100)
  repo_url     = "https://github.com/sohamb17/streamforge.git"
  go_version   = "1.26.0"
  snapshot_uri = "s3://${aws_s3_bucket.snapshots.bucket}"
}

resource "aws_key_pair" "admin" {
  key_name   = "streamforge-admin"
  public_key = var.ssh_public_key
}

resource "aws_instance" "store" {
  count                  = 5
  ami                    = data.aws_ssm_parameter.al2023_arm64.value
  instance_type          = var.store_instance_type
  subnet_id              = aws_subnet.zone[local.store_zone[count.index]].id
  private_ip             = local.store_ips[count.index]
  vpc_security_group_ids = [aws_security_group.cluster.id]
  key_name               = aws_key_pair.admin.key_name
  iam_instance_profile   = aws_iam_instance_profile.node.name

  # gp3 root volume holds the WAL. 3,000 IOPS baseline is included in the
  # price; fsync latency on it is part of what the commit numbers measure.
  root_block_device {
    volume_type = "gp3"
    volume_size = 16
    encrypted   = true
  }

  metadata_options {
    http_tokens = "required" # IMDSv2 only
  }

  user_data = templatefile("${path.module}/templates/storenode.sh.tftpl", {
    node_id      = count.index + 1
    peers        = local.peers
    repo_url     = local.repo_url
    git_ref      = var.git_ref
    go_version   = local.go_version
    fsync        = var.store_fsync
    snapshot_uri = "${local.snapshot_uri}/node-${count.index + 1}"
  })
  user_data_replace_on_change = true

  tags = { Name = "streamforge-store-${count.index + 1}", Role = "storenode", RaftID = tostring(count.index + 1) }
}

resource "aws_instance" "services" {
  ami                    = data.aws_ssm_parameter.al2023_arm64.value
  instance_type          = var.services_instance_type
  subnet_id              = aws_subnet.zone[local.services_az].id
  private_ip             = local.services_ip
  vpc_security_group_ids = [aws_security_group.cluster.id]
  key_name               = aws_key_pair.admin.key_name
  iam_instance_profile   = aws_iam_instance_profile.node.name

  root_block_device {
    volume_type = "gp3"
    volume_size = 40
    encrypted   = true
  }

  metadata_options {
    http_tokens = "required"
  }

  user_data = templatefile("${path.module}/templates/services.sh.tftpl", {
    store_peers = local.peers
    repo_url    = local.repo_url
    git_ref     = var.git_ref
  })
  user_data_replace_on_change = true

  tags = { Name = "streamforge-services", Role = "services" }
}
