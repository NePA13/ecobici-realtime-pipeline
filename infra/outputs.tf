output "dashboard_url" {
  description = "Live map"
  value       = "https://${aws_cloudfront_distribution.dashboard.domain_name}"
}

output "api_url" {
  value = aws_apigatewayv2_api.http.api_endpoint
}

output "cloudwatch_dashboard" {
  value = "https://${var.aws_region}.console.aws.amazon.com/cloudwatch/home?region=${var.aws_region}#dashboards/dashboard/${aws_cloudwatch_dashboard.pipeline.dashboard_name}"
}

output "kinesis_stream" {
  value = aws_kinesis_stream.stations.name
}
