output "store_nodes" {
  description = "Raft node id => zone, private IP, public IP."
  value = {
    for i, inst in aws_instance.store : tostring(i + 1) => {
      zone       = inst.availability_zone
      private_ip = inst.private_ip
      public_ip  = inst.public_ip
    }
  }
}

output "services_public_ip" {
  value = aws_instance.services.public_ip
}

output "store_peers" {
  description = "The -store / -peers flag value for clients and tools."
  value       = local.peers
}

output "zones" {
  description = "Zone index => AZ name, for zone-outage.sh."
  value       = { for i, s in aws_subnet.zone : tostring(i) => s.availability_zone }
}

output "snapshot_bucket" {
  value = aws_s3_bucket.snapshots.bucket
}

output "ssh_services" {
  value = "ssh ec2-user@${aws_instance.services.public_ip}"
}
