# Kubernetes & Helm Deployment Guide

## Quick Start

```bash
# 1. Install Helm (if not already)
curl https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | bash

# 2. Add Bitnami Helm repo for dependencies
helm repo add bitnami https://charts.bitnami.com/bitnami
helm repo update

# 3. Deploy the payment system to staging
helm install payment-system ./helm/payment-system \
  -n payment-system \
  --create-namespace \
  -f helm/payment-system/values-staging.yaml

# 4. Monitor deployment
kubectl get pods -n payment-system
kubectl logs -n payment-system -l app=payment-service -f

# 5. Port-forward to test locally
kubectl port-forward -n payment-system svc/payment-service 8080:8080
curl http://localhost:8080/payments -X POST \
  -H "Content-Type: application/json" \
  -d '{"idempotencyKey":"test-1", "senderId":"alice", "recieverId":"bob"}'
```

---

## Helm Values (Staging)

Create `helm/payment-system/values-staging.yaml`:

```yaml
# Global namespace config
namespace: payment-system

# Replicas per service
replicas: 2

# Image pull policy
image:
  pullPolicy: IfNotPresent
  registry: gcr.io/your-project  # Cloud Registry

# Services config
services:
  payment-service:
    port: 8080
    replicas: 2
    resources:
      requests:
        memory: "512Mi"
        cpu: "250m"
      limits:
        memory: "1Gi"
        cpu: "500m"
  
  debit-service:
    port: 8082
    replicas: 2
  
  credit-service:
    port: 8084
    replicas: 2
  
  transaction-service:
    port: 8081
    replicas: 1

# MySQL (via Bitnami dependency)
mysql:
  enabled: true
  auth:
    rootPassword: "${DB_ROOT_PASSWORD}"
    username: "payment_user"
    password: "${DB_USER_PASSWORD}"
  
  databases:
    payment_db: {}
    debit_db: {}
    credit_db: {}
    transaction_db: {}
    ledger_db: {}
  
  metrics:
    enabled: true
    serviceMonitor:
      enabled: true  # For Prometheus

# Kafka (via MSK or on-cluster Strimzi)
kafka:
  brokers: "kafka-broker-0.kafka-headless.kafka:9092"
  sasl:
    enabled: true
    mechanism: PLAIN
    username: "${KAFKA_USERNAME}"
    password: "${KAFKA_PASSWORD}"
  tls:
    enabled: true

# Observability
observability:
  prometheus:
    enabled: true
    retention: 30d
  
  grafana:
    enabled: true
    adminPassword: "${GRAFANA_ADMIN_PASSWORD}"
  
  jaeger:
    enabled: true
    samplingRate: 1.0  # Sample all traces for staging

# Ingress (expose API)
ingress:
  enabled: true
  className: alb  # ALB on AWS EKS
  annotations:
    alb.ingress.kubernetes.io/target-type: ip
    alb.ingress.kubernetes.io/scheme: internet-facing
  
  hosts:
    - host: api-staging.example.com
      paths:
        - path: /
          service: payment-service
          port: 8080

# Secrets
secrets:
  databasePassword: "${DB_USER_PASSWORD}"
  kafkaPassword: "${KAFKA_PASSWORD}"
  jwtSecret: "${JWT_SECRET}"

# Autoscaling
autoscaling:
  enabled: true
  minReplicas: 2
  maxReplicas: 10
  targetCPUUtilizationPercentage: 70
  targetMemoryUtilizationPercentage: 80
```

---

## Kubernetes Deployment Example

Create `helm/payment-system/templates/payment-service-deployment.yaml`:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .Release.Name }}-payment-service
  namespace: {{ .Release.Namespace }}
  labels:
    app: payment-service
    release: {{ .Release.Name }}
spec:
  replicas: {{ .Values.services.payment-service.replicas }}
  selector:
    matchLabels:
      app: payment-service
  template:
    metadata:
      labels:
        app: payment-service
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8080"
        prometheus.io/path: "/actuator/prometheus"
    spec:
      serviceAccountName: {{ .Release.Name }}-payment-service
      
      # Init container: wait for MySQL
      initContainers:
      - name: wait-for-db
        image: busybox:1.35
        command: ['sh', '-c', 'until nc -z mysql:3306; do echo waiting for db; sleep 2; done']
      
      containers:
      - name: payment-service
        image: "{{ .Values.image.registry }}/payment-service:{{ .Chart.AppVersion }}"
        imagePullPolicy: {{ .Values.image.pullPolicy }}
        
        ports:
        - name: http
          containerPort: {{ .Values.services.payment-service.port }}
          protocol: TCP
        
        # Health checks
        livenessProbe:
          httpGet:
            path: /actuator/health/liveness
            port: http
          initialDelaySeconds: 30
          periodSeconds: 10
          failureThreshold: 3
        
        readinessProbe:
          httpGet:
            path: /actuator/health/readiness
            port: http
          initialDelaySeconds: 20
          periodSeconds: 5
          failureThreshold: 3
        
        # Environment variables from secrets & configmaps
        env:
        - name: SPRING_DATASOURCE_URL
          value: "jdbc:mysql://mysql:3306/payment_db"
        - name: SPRING_DATASOURCE_USERNAME
          valueFrom:
            secretKeyRef:
              name: {{ .Release.Name }}-secrets
              key: db-user
        - name: SPRING_DATASOURCE_PASSWORD
          valueFrom:
            secretKeyRef:
              name: {{ .Release.Name }}-secrets
              key: db-password
        
        - name: SPRING_KAFKA_BOOTSTRAP_SERVERS
          value: "{{ .Values.kafka.brokers }}"
        - name: SPRING_KAFKA_SECURITY_PROTOCOL
          value: "SASL_SSL"
        - name: SPRING_KAFKA_PROPERTIES_SASL_MECHANISM
          value: "{{ .Values.kafka.sasl.mechanism }}"
        - name: SPRING_KAFKA_PROPERTIES_SASL_JAAS_CONFIG
          valueFrom:
            secretKeyRef:
              name: {{ .Release.Name }}-kafka-secrets
              key: sasl-jaas-config
        
        - name: SPRING_ZIPKIN_BASE_URL
          value: "http://jaeger-collector:9411"
        
        - name: LOGGING_LEVEL_COM_TUSHAR
          value: "DEBUG"
        
        # Resource requests/limits
        resources:
          requests:
            memory: {{ .Values.services.payment-service.resources.requests.memory }}
            cpu: {{ .Values.services.payment-service.resources.requests.cpu }}
          limits:
            memory: {{ .Values.services.payment-service.resources.limits.memory }}
            cpu: {{ .Values.services.payment-service.resources.limits.cpu }}
        
        # Securely mount configs
        volumeMounts:
        - name: config
          mountPath: /etc/config
          readOnly: true
      
      volumes:
      - name: config
        configMap:
          name: {{ .Release.Name }}-payment-config

---
apiVersion: v1
kind: Service
metadata:
  name: payment-service
  namespace: {{ .Release.Namespace }}
  labels:
    app: payment-service
spec:
  type: ClusterIP
  ports:
  - port: {{ .Values.services.payment-service.port }}
    targetPort: http
    protocol: TCP
    name: http
  selector:
    app: payment-service

---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ .Release.Name }}-payment-service
  namespace: {{ .Release.Namespace }}
```

---

## Terraform Module Example (AWS)

Create `terraform/modules/payment-system/main.tf`:

```hcl
# EKS Cluster
resource "aws_eks_cluster" "payment" {
  name            = var.cluster_name
  role_arn        = aws_iam_role.eks_cluster.arn
  version         = var.k8s_version

  vpc_config {
    subnet_ids = var.subnet_ids
  }
}

# EKS Node Group
resource "aws_eks_node_group" "payment" {
  cluster_name    = aws_eks_cluster.payment.name
  node_group_name = "payment-ng"
  node_role_arn   = aws_iam_role.eks_node.arn
  subnet_ids      = var.subnet_ids

  scaling_config {
    desired_size = 3
    max_size     = 10
    min_size     = 3
  }

  instance_types = ["t3.medium"]
}

# RDS MySQL
resource "aws_db_instance" "payment" {
  identifier          = var.db_identifier
  engine              = "mysql"
  engine_version      = "8.0"
  instance_class      = "db.t3.small"
  allocated_storage   = 20
  
  db_name  = "payment_db"
  username = var.db_user
  password = random_password.db_password.result
  
  multi_az = true
  backup_retention_period = 30
  
  skip_final_snapshot = false
  final_snapshot_identifier = "${var.cluster_name}-final-snapshot"
}

# MSK (Kafka)
resource "aws_msk_cluster" "payment" {
  cluster_name           = "${var.cluster_name}-kafka"
  kafka_version          = "3.5.0"
  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type   = "kafka.t3.small"
    storage_info {
      ebs_storage_info {
        volume_size = 100
      }
    }
  }

  client_authentication {
    sasl {
      iam = true
    }
  }

  encryption_info {
    encryption_at_rest {
      enabled = true
    }
  }

  cloudwatch_logs_enabled = true
}

# Outputs
output "eks_endpoint" {
  value = aws_eks_cluster.payment.endpoint
}

output "rds_endpoint" {
  value = aws_db_instance.payment.endpoint
}

output "kafka_brokers" {
  value = aws_msk_cluster.payment.bootstrap_brokers_tls
}
```

Create `terraform/modules/payment-system/variables.tf`:

```hcl
variable "cluster_name" {
  type = string
}

variable "k8s_version" {
  default = "1.27"
}

variable "subnet_ids" {
  type = list(string)
}

variable "db_user" {
  type = string
}

variable "db_identifier" {
  type = string
}
```

---

## Enhanced Docker Compose (with Security)

Update `docker-compose.yml` for staging/local testing with env vars:

```yaml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
    networks:
      - payment-network

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://${KAFKA_HOST:-localhost}:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_LOG_RETENTION_HOURS: 168
    networks:
      - payment-network
    healthcheck:
      test: kafka-broker-api-versions --bootstrap-server localhost:9092
      interval: 5s
      timeout: 10s
      retries: 5

  mysql-payment:
    image: mysql:8
    container_name: mysql-payment
    environment:
      MYSQL_ROOT_PASSWORD: ${DB_ROOT_PASSWORD:-root}
      MYSQL_DATABASE: payment_db
      MYSQL_USER: ${DB_USER:-payment_user}
      MYSQL_PASSWORD: ${DB_PASSWORD:-payment_pass}
    ports:
      - "3307:3306"
    volumes:
      - mysql-payment-data:/var/lib/mysql
    networks:
      - payment-network
    healthcheck:
      test: ["CMD", "mysqladmin", "ping", "-h", "localhost"]

  # ... More services similarly

networks:
  payment-network:
    driver: bridge

volumes:
  mysql-payment-data:
  mysql-debit-data:
  mysql-credit-data:
  mysql-transaction-data:
```

Usage:

```bash
# Run with environment file
cat > .env-staging <<EOF
DB_ROOT_PASSWORD=secure_root_pass
DB_USER=payment_user
DB_PASSWORD=secure_password
KAFKA_HOST=localhost
EOF

docker-compose -f docker-compose.yml --env-file .env-staging up -d
```

---

## Next: Code Patches for High-Priority Issues

See separate file: `IMPLEMENTATION_PATCHES.md`
