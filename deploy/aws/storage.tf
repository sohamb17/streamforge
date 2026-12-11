# Off-box copies of each node's Raft snapshot. A node that loses its disk can
# be reseeded from here (or simply rejoin and receive InstallSnapshot from the
# leader); the copies also let you inspect state after the instances are gone.
resource "random_id" "bucket" {
  byte_length = 4
}

resource "aws_s3_bucket" "snapshots" {
  bucket        = "streamforge-snapshots-${random_id.bucket.hex}"
  force_destroy = true # terraform destroy must leave nothing billable behind
}

resource "aws_s3_bucket_public_access_block" "snapshots" {
  bucket                  = aws_s3_bucket.snapshots.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "snapshots" {
  bucket = aws_s3_bucket.snapshots.id
  rule {
    id     = "expire-old-snapshots"
    status = "Enabled"
    filter {}
    expiration {
      days = 7
    }
  }
}

data "aws_iam_policy_document" "assume_ec2" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "node" {
  name               = "streamforge-node"
  assume_role_policy = data.aws_iam_policy_document.assume_ec2.json
}

data "aws_iam_policy_document" "snapshots" {
  statement {
    actions   = ["s3:PutObject", "s3:GetObject"]
    resources = ["${aws_s3_bucket.snapshots.arn}/*"]
  }
  statement {
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.snapshots.arn]
  }
}

resource "aws_iam_role_policy" "snapshots" {
  name   = "snapshots"
  role   = aws_iam_role.node.id
  policy = data.aws_iam_policy_document.snapshots.json
}

resource "aws_iam_instance_profile" "node" {
  name = "streamforge-node"
  role = aws_iam_role.node.name
}
