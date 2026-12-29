# Infrastructure as Code (Terraform)

Planned AWS Cloud-Native modules (Week 3):
- `s3_landing`: Encrypted landing bucket for inbound FHIR/X12 payloads
- `sqs_pipeline`: Main ingestion queue + Dead-Letter Queue (DLQ) with redrive policy
- `compute`: ECS Fargate / Lambda worker with least-privilege IAM roles
- `database`: PostgreSQL (RDS) + AWS Secrets Manager integration
