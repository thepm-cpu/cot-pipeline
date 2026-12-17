data "aws_ec2_instance_type" "server" {
  instance_type = var.instance_type
}

locals {
  arch         = contains(data.aws_ec2_instance_type.server.supported_architectures, "arm64") ? "arm64" : "x86_64"
  platform     = local.arch == "arm64" ? "linux/arm64" : "linux/amd64"
  compose_path = var.compose_version == "latest" ? "latest/download" : "download/${var.compose_version}"
}

# The newest Amazon Linux 2023 image for this architecture, published by AWS.
data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-${local.arch}"
}

resource "aws_instance" "server" {
  ami                    = data.aws_ssm_parameter.al2023.insecure_value
  instance_type          = var.instance_type
  subnet_id              = aws_subnet.public.id
  vpc_security_group_ids = [aws_security_group.server.id]
  iam_instance_profile   = aws_iam_instance_profile.server.name

  # First-boot setup: Docker, Compose, swap, settings, deploy script.
  user_data = templatefile("${path.module}/templates/user_data.sh.tftpl", {
    region        = var.region
    ecr_repo_url  = aws_ecr_repository.app.repository_url
    ecr_repo_name = aws_ecr_repository.app.name
    bucket        = aws_s3_bucket.data.bucket
    ssm_prefix    = "/${var.project}"
    swap_mb       = var.swap_mb
    compose_path  = local.compose_path
    deploy_script = file("${path.module}/../deploy/bin/cotpipe-deploy")
  })
  # The server is disposable: a changed setup builds a fresh one, which restores its data from S3.
  user_data_replace_on_change = true

  credit_specification {
    cpu_credits = "standard" # never pay extra for CPU bursts
  }

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required" # IMDSv2 only
    http_put_response_hop_limit = 2          # so containers can use the server's role
  }

  root_block_device {
    volume_type = "gp3"
    volume_size = var.root_volume_gb
    encrypted   = true
  }

  tags = { Name = var.project }

  lifecycle {
    ignore_changes = [ami] # don't rebuild the server each time AWS publishes a new image
  }

  # The first boot downloads packages, so the route to the internet must exist first.
  depends_on = [aws_route_table_association.public, aws_internet_gateway.main]
}
