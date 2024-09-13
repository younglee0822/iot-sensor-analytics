terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "project" {
  type    = string
  default = "iot-sensor-analytics"
}

resource "aws_kinesis_stream" "sensors" {
  name             = "${var.project}-sensors"
  shard_count      = 2
  retention_period = 24
}

resource "aws_sns_topic" "alerts" {
  name = "${var.project}-alerts"
}

resource "aws_cloudwatch_metric_alarm" "overheat" {
  alarm_name          = "${var.project}-overheat"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "AverageTemperature"
  namespace           = "Factory/IoT"
  period              = 60
  statistic           = "Average"
  threshold           = 95
  alarm_description   = "Machine overheating threshold breached"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

output "kinesis_stream" {
  value = aws_kinesis_stream.sensors.name
}

output "sns_alerts_topic" {
  value = aws_sns_topic.alerts.arn
}
