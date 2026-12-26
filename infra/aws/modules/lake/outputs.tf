output "lake_bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "lake_bucket_arn" {
  value = aws_s3_bucket.lake.arn
}

output "logs_bucket" {
  value = aws_s3_bucket.logs.bucket
}

output "glue_database" {
  value = aws_glue_catalog_database.lake.name
}

output "glue_crawler" {
  value = aws_glue_crawler.lake.name
}

output "glue_crawler_arn" {
  value = aws_glue_crawler.lake.arn
}
