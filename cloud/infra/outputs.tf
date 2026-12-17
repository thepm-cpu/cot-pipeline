output "server_id" {
  description = "The EC2 server."
  value       = aws_instance.server.id
}

output "data_bucket" {
  description = "Upload your existing data folder here, under data/, before the first deploy."
  value       = aws_s3_bucket.data.bucket
}

output "secret_parameters" {
  description = "Put the real values into these in the AWS console (Systems Manager > Parameter Store)."
  value       = sort([for p in aws_ssm_parameter.secret : p.name])
}

output "github_variables" {
  description = "Add these in GitHub: repo Settings > Secrets and variables > Actions > Variables."
  value = {
    AWS_REGION     = var.region
    AWS_ROLE_ARN   = aws_iam_role.github_deploy.arn
    ECR_REPOSITORY = aws_ecr_repository.app.repository_url
    IMAGE_PLATFORM = local.platform
    SERVER_TAG     = var.project
  }
}

output "connect_command" {
  description = "Open a shell on the server. No SSH key or open port needed."
  value       = "aws ssm start-session --target ${aws_instance.server.id} --region ${var.region}"
}
