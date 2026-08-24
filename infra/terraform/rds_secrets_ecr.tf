resource "random_password" "rds" {
  count   = var.enable_rds ? 1 : 0
  length  = 24
  special = false
}

resource "aws_secretsmanager_secret" "warehouse" {
  name                    = "${var.project_name}/warehouse"
  recovery_window_in_days = 0
}

resource "aws_secretsmanager_secret_version" "warehouse" {
  secret_id = aws_secretsmanager_secret.warehouse.id
  secret_string = jsonencode({
    username = "specimenflow"
    password = var.enable_rds ? random_password.rds[0].result : "set-via-compose"
    engine   = "postgres"
    host     = var.enable_rds ? aws_db_instance.warehouse[0].address : "localhost"
    port     = 5432
    dbname   = "warehouse"
  })
}

resource "aws_security_group" "rds" {
  count       = var.enable_rds ? 1 : 0
  name        = "${var.project_name}-rds"
  description = "SpecimenFlow warehouse"
  vpc_id      = data.aws_vpc.default[0].id

  ingress {
    from_port   = 5432
    to_port     = 5432
    protocol    = "tcp"
    cidr_blocks = [var.allowed_cidr]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_db_subnet_group" "warehouse" {
  count      = var.enable_rds ? 1 : 0
  name       = "${var.project_name}-warehouse"
  subnet_ids = local.subnet_ids
}

resource "aws_db_instance" "warehouse" {
  count                      = var.enable_rds ? 1 : 0
  identifier                 = "${var.project_name}-warehouse"
  engine                     = "postgres"
  engine_version             = "16"
  instance_class             = var.db_instance_class
  allocated_storage          = 20
  storage_type               = "gp3"
  storage_encrypted          = true
  username                   = "specimenflow"
  password                   = random_password.rds[0].result
  db_name                    = "warehouse"
  db_subnet_group_name       = aws_db_subnet_group.warehouse[0].name
  vpc_security_group_ids     = [aws_security_group.rds[0].id]
  publicly_accessible        = true
  backup_retention_period    = 1
  delete_automated_backups   = true
  skip_final_snapshot        = true
  deletion_protection        = false
  apply_immediately          = true
  auto_minor_version_upgrade = true
  tags = {
    Project = var.project_name
  }
}

resource "aws_ecr_repository" "pipeline" {
  name                 = "${var.project_name}-pipeline"
  image_tag_mutability = "MUTABLE"
  force_delete         = true
  image_scanning_configuration {
    scan_on_push = true
  }
  encryption_configuration {
    encryption_type = "AES256"
  }
}
