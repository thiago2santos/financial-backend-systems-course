# 🏦 Module 09: Production Financial Systems

> **Deploy and operate world-class financial systems with monitoring, security, and compliance**

## 🎯 **Learning Objectives**

By the end of this module, you will:
- ✅ Deploy reactive financial systems to production environments
- ✅ Implement comprehensive monitoring and observability
- ✅ Secure financial applications with industry best practices
- ✅ Ensure compliance with Brazilian financial regulations
- ✅ Build resilient, scalable financial infrastructure

---

## 📚 **Module Content**

### **Lesson 9.1: Production Deployment Strategies (90 min)**
*Deploying financial systems with zero-downtime and high availability*

#### **Containerized Financial Applications**
```dockerfile
# Multi-stage build for financial applications
FROM registry.access.redhat.com/ubi8/openjdk-17:1.14 AS builder

# Copy source and build
COPY --chown=185 . /app
WORKDIR /app
RUN ./mvnw clean package -DskipTests

# Production image
FROM registry.access.redhat.com/ubi8/openjdk-17-runtime:1.14

# Security: Run as non-root user
USER 185

# Copy application
COPY --from=builder --chown=185 /app/target/quarkus-app /deployments/

# Financial system specific configurations
ENV JAVA_OPTS="-Dquarkus.http.host=0.0.0.0 -Djava.util.logging.manager=org.jboss.logmanager.LogManager"
ENV JAVA_APP_JAR="/deployments/quarkus-run.jar"

# Health check for financial services
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
  CMD curl -f http://localhost:8080/q/health || exit 1

EXPOSE 8080
```

#### **Kubernetes Deployment for Financial Services**
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: wallet-service
  namespace: financial-prod
  labels:
    app: wallet-service
    tier: financial
spec:
  replicas: 5
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0  # Zero-downtime for financial services
  selector:
    matchLabels:
      app: wallet-service
  template:
    metadata:
      labels:
        app: wallet-service
        version: v1.0.0
    spec:
      securityContext:
        runAsNonRoot: true
        runAsUser: 185
        fsGroup: 185
      containers:
      - name: wallet-service
        image: financial-registry/wallet-service:v1.0.0
        ports:
        - containerPort: 8080
          name: http
        - containerPort: 9090
          name: metrics
        env:
        - name: QUARKUS_DATASOURCE_REACTIVE_URL
          valueFrom:
            secretKeyRef:
              name: database-credentials
              key: url
        - name: QUARKUS_DATASOURCE_USERNAME
          valueFrom:
            secretKeyRef:
              name: database-credentials
              key: username
        - name: QUARKUS_DATASOURCE_PASSWORD
          valueFrom:
            secretKeyRef:
              name: database-credentials
              key: password
        resources:
          requests:
            memory: "512Mi"
            cpu: "500m"
          limits:
            memory: "2Gi"
            cpu: "2000m"
        livenessProbe:
          httpGet:
            path: /q/health/live
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 10
        readinessProbe:
          httpGet:
            path: /q/health/ready
            port: 8080
          initialDelaySeconds: 5
          periodSeconds: 5
        # Financial data protection
        volumeMounts:
        - name: tls-certs
          mountPath: /etc/tls
          readOnly: true
      volumes:
      - name: tls-certs
        secret:
          secretName: wallet-service-tls
---
apiVersion: v1
kind: Service
metadata:
  name: wallet-service
  namespace: financial-prod
spec:
  selector:
    app: wallet-service
  ports:
  - name: http
    port: 80
    targetPort: 8080
  - name: metrics
    port: 9090
    targetPort: 9090
  type: ClusterIP
```

#### **Blue-Green Deployment for Financial Systems**
```java
@ApplicationScoped
public class DeploymentHealthChecker {
    
    @ConfigProperty(name = "deployment.version")
    String deploymentVersion;
    
    @ConfigProperty(name = "deployment.environment")
    String environment;
    
    public Uni<HealthCheckResult> performComprehensiveHealthCheck() {
        return Uni.combine().all().unis(
            checkDatabaseConnectivity(),
            checkExternalServiceConnectivity(),
            checkFinancialDataIntegrity(),
            checkRegulatoryCompliance(),
            checkSecurityConfiguration()
        ).asTuple()
        .map(this::combineHealthResults);
    }
    
    private Uni<HealthResult> checkFinancialDataIntegrity() {
        return Uni.createFrom().item(() -> {
            // Verify critical financial data consistency
            BigDecimal totalBalances = accountService.getTotalBalances();
            BigDecimal totalTransactions = transactionService.getTotalTransactionValue();
            
            if (Math.abs(totalBalances.subtract(totalTransactions).doubleValue()) > 0.01) {
                return HealthResult.critical("Financial data integrity check failed");
            }
            
            return HealthResult.healthy("Financial data integrity verified");
        });
    }
    
    private Uni<HealthResult> checkRegulatoryCompliance() {
        return complianceService.validateCurrentCompliance()
            .map(compliance -> {
                if (!compliance.isCompliant()) {
                    return HealthResult.critical("Regulatory compliance check failed");
                }
                return HealthResult.healthy("Regulatory compliance verified");
            });
    }
}
```

---

### **Lesson 9.2: Monitoring and Observability (90 min)**
*Comprehensive monitoring for financial systems with metrics, logs, and traces*

#### **Financial Metrics and KPIs**
```java
@ApplicationScoped
public class FinancialMetricsCollector {
    
    @Inject
    MeterRegistry meterRegistry;
    
    private final Counter transactionCounter;
    private final Timer transactionProcessingTime;
    private final Gauge accountBalanceGauge;
    private final Counter fraudDetectionCounter;
    
    public FinancialMetricsCollector(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        
        // Business metrics
        this.transactionCounter = Counter.builder("financial.transactions.total")
            .description("Total number of financial transactions")
            .tag("type", "all")
            .register(meterRegistry);
            
        this.transactionProcessingTime = Timer.builder("financial.transaction.processing.time")
            .description("Time taken to process financial transactions")
            .register(meterRegistry);
            
        this.accountBalanceGauge = Gauge.builder("financial.accounts.total.balance")
            .description("Total balance across all accounts")
            .register(meterRegistry, this, FinancialMetricsCollector::getTotalBalance);
            
        this.fraudDetectionCounter = Counter.builder("financial.fraud.detections")
            .description("Number of fraud detections")
            .register(meterRegistry);
    }
    
    public void recordTransaction(TransactionType type, BigDecimal amount, Duration processingTime) {
        transactionCounter.increment(
            Tags.of(
                "type", type.name(),
                "currency", "BRL",
                "amount_range", getAmountRange(amount)
            )
        );
        
        transactionProcessingTime.record(processingTime);
    }
    
    public void recordFraudDetection(FraudType fraudType, String accountId) {
        fraudDetectionCounter.increment(
            Tags.of(
                "fraud_type", fraudType.name(),
                "severity", fraudType.getSeverity().name()
            )
        );
    }
    
    private double getTotalBalance() {
        return accountService.getTotalBalances().doubleValue();
    }
    
    // PIX-specific metrics
    public void recordPIXTransaction(PIXTransactionType type, Duration processingTime) {
        Timer.Sample sample = Timer.start(meterRegistry);
        sample.stop(Timer.builder("financial.pix.processing.time")
            .tag("type", type.name())
            .register(meterRegistry));
            
        Counter.builder("financial.pix.transactions")
            .tag("type", type.name())
            .tag("status", "completed")
            .register(meterRegistry)
            .increment();
    }
}
```

#### **Distributed Tracing for Financial Operations**
```java
@ApplicationScoped
public class TracedFinancialService {
    
    @Inject
    Tracer tracer;
    
    @Traced(operationName = "process-financial-transfer")
    public Uni<TransferResult> processTransfer(TransferRequest request) {
        Span span = tracer.activeSpan();
        span.setTag("transfer.amount", request.getAmount().toString());
        span.setTag("transfer.currency", request.getCurrency().getCurrencyCode());
        span.setTag("transfer.type", request.getType().name());
        
        return validateTransfer(request)
            .flatMap(this::executeTransfer)
            .invoke(result -> {
                span.setTag("transfer.result", result.getStatus().name());
                span.setTag("transfer.id", result.getTransactionId());
            })
            .onFailure().invoke(ex -> {
                span.setTag("error", true);
                span.setTag("error.message", ex.getMessage());
                span.log(Map.of("event", "error", "error.object", ex));
            });
    }
    
    @Traced(operationName = "validate-transfer")
    private Uni<ValidatedTransfer> validateTransfer(TransferRequest request) {
        return Uni.combine().all().unis(
            validateAccount(request.getFromAccountId()),
            validateAccount(request.getToAccountId()),
            validateAmount(request.getAmount()),
            validateLimits(request)
        ).asTuple()
        .map(tuple -> new ValidatedTransfer(request, tuple));
    }
    
    @Traced(operationName = "execute-transfer")
    private Uni<TransferResult> executeTransfer(ValidatedTransfer transfer) {
        Span span = tracer.activeSpan();
        
        return accountService.debitAccount(transfer.getFromAccountId(), transfer.getAmount())
            .invoke(debit -> span.log(Map.of("event", "account-debited", "account", transfer.getFromAccountId())))
            .flatMap(debit -> 
                accountService.creditAccount(transfer.getToAccountId(), transfer.getAmount())
                    .invoke(credit -> span.log(Map.of("event", "account-credited", "account", transfer.getToAccountId())))
            )
            .map(credit -> TransferResult.success(UUID.randomUUID().toString()));
    }
}
```

#### **Financial System Dashboards**
```yaml
# Grafana Dashboard Configuration for Financial Systems
apiVersion: v1
kind: ConfigMap
metadata:
  name: financial-dashboard
data:
  financial-overview.json: |
    {
      "dashboard": {
        "title": "Financial System Overview",
        "panels": [
          {
            "title": "Transaction Volume",
            "type": "graph",
            "targets": [
              {
                "expr": "rate(financial_transactions_total[5m])",
                "legendFormat": "Transactions/sec"
              }
            ]
          },
          {
            "title": "Transaction Processing Time",
            "type": "graph",
            "targets": [
              {
                "expr": "histogram_quantile(0.95, financial_transaction_processing_time_bucket)",
                "legendFormat": "95th percentile"
              },
              {
                "expr": "histogram_quantile(0.50, financial_transaction_processing_time_bucket)",
                "legendFormat": "50th percentile"
              }
            ]
          },
          {
            "title": "Account Balance Distribution",
            "type": "pie",
            "targets": [
              {
                "expr": "financial_accounts_total_balance",
                "legendFormat": "Total Balance"
              }
            ]
          },
          {
            "title": "Fraud Detection Rate",
            "type": "stat",
            "targets": [
              {
                "expr": "rate(financial_fraud_detections[1h])",
                "legendFormat": "Fraud/hour"
              }
            ]
          },
          {
            "title": "PIX Transaction Success Rate",
            "type": "gauge",
            "targets": [
              {
                "expr": "rate(financial_pix_transactions{status=\"completed\"}[5m]) / rate(financial_pix_transactions[5m]) * 100",
                "legendFormat": "Success Rate %"
              }
            ]
          }
        ]
      }
    }
```

#### **Alerting for Financial Systems**
```yaml
# Prometheus Alerting Rules for Financial Systems
groups:
- name: financial-system-alerts
  rules:
  - alert: HighTransactionFailureRate
    expr: rate(financial_transactions_total{status="failed"}[5m]) / rate(financial_transactions_total[5m]) > 0.05
    for: 2m
    labels:
      severity: critical
      service: financial-system
    annotations:
      summary: "High transaction failure rate detected"
      description: "Transaction failure rate is {{ $value | humanizePercentage }} over the last 5 minutes"
      
  - alert: PIXProcessingTimeout
    expr: histogram_quantile(0.95, financial_pix_processing_time_bucket) > 8
    for: 1m
    labels:
      severity: critical
      service: pix-processing
    annotations:
      summary: "PIX processing time exceeding SLA"
      description: "95th percentile PIX processing time is {{ $value }}s, exceeding 8s SLA"
      
  - alert: FraudDetectionSpike
    expr: rate(financial_fraud_detections[10m]) > 10
    for: 1m
    labels:
      severity: warning
      service: fraud-detection
    annotations:
      summary: "Unusual spike in fraud detections"
      description: "Fraud detection rate is {{ $value }} per minute over the last 10 minutes"
      
  - alert: DatabaseConnectionPoolExhaustion
    expr: hikaricp_connections_active / hikaricp_connections_max > 0.9
    for: 2m
    labels:
      severity: warning
      service: database
    annotations:
      summary: "Database connection pool near exhaustion"
      description: "Database connection pool is {{ $value | humanizePercentage }} full"
```

---

### **Lesson 9.3: Security and Compliance (90 min)**
*Securing financial applications and ensuring regulatory compliance*

#### **Financial Data Encryption**
```java
@ApplicationScoped
public class FinancialDataEncryption {
    
    @ConfigProperty(name = "encryption.key.financial-data")
    String encryptionKey;
    
    private final AESUtil aesUtil;
    
    public FinancialDataEncryption() {
        this.aesUtil = new AESUtil();
    }
    
    public String encryptSensitiveData(String data) {
        try {
            return aesUtil.encrypt(data, encryptionKey);
        } catch (Exception e) {
            throw new EncryptionException("Failed to encrypt sensitive financial data", e);
        }
    }
    
    public String decryptSensitiveData(String encryptedData) {
        try {
            return aesUtil.decrypt(encryptedData, encryptionKey);
        } catch (Exception e) {
            throw new DecryptionException("Failed to decrypt sensitive financial data", e);
        }
    }
    
    // PII encryption for LGPD compliance
    public UserData encryptPII(UserData userData) {
        return UserData.builder()
            .id(userData.getId())
            .name(encryptSensitiveData(userData.getName()))
            .cpf(encryptSensitiveData(userData.getCpf()))
            .email(encryptSensitiveData(userData.getEmail()))
            .phone(encryptSensitiveData(userData.getPhone()))
            .address(encryptSensitiveData(userData.getAddress()))
            .build();
    }
}
```

#### **Authentication and Authorization**
```java
@ApplicationScoped
public class FinancialSecurityService {
    
    @Inject
    JsonWebToken jwt;
    
    public Uni<AuthenticationResult> authenticateUser(String token) {
        return Uni.createFrom().item(() -> {
            try {
                // Validate JWT token
                if (!isValidToken(token)) {
                    return AuthenticationResult.failed("Invalid token");
                }
                
                // Extract user information
                String userId = jwt.getClaim("sub");
                Set<String> roles = jwt.getClaimAsStringSet("roles");
                
                // Additional financial system validations
                if (!hasFinancialAccess(userId)) {
                    return AuthenticationResult.failed("No financial system access");
                }
                
                return AuthenticationResult.success(userId, roles);
                
            } catch (Exception e) {
                return AuthenticationResult.failed("Authentication error: " + e.getMessage());
            }
        });
    }
    
    public boolean authorizeFinancialOperation(String userId, FinancialOperation operation) {
        // Role-based authorization
        Set<String> userRoles = getUserRoles(userId);
        
        return switch (operation.getType()) {
            case TRANSFER -> userRoles.contains("TRANSFER_USER") || userRoles.contains("ADMIN");
            case BALANCE_INQUIRY -> userRoles.contains("READ_USER") || userRoles.contains("TRANSFER_USER") || userRoles.contains("ADMIN");
            case ACCOUNT_CREATION -> userRoles.contains("ADMIN");
            case COMPLIANCE_REPORT -> userRoles.contains("COMPLIANCE_OFFICER") || userRoles.contains("ADMIN");
        };
    }
    
    // Multi-factor authentication for high-value transactions
    public Uni<MFAResult> requireMFA(String userId, BigDecimal amount) {
        if (amount.compareTo(MFA_THRESHOLD) > 0) {
            return mfaService.sendMFAChallenge(userId)
                .map(challenge -> MFAResult.required(challenge.getChallengeId()));
        }
        
        return Uni.createFrom().item(MFAResult.notRequired());
    }
}
```

#### **LGPD Compliance Implementation**
```java
@ApplicationScoped
public class LGPDComplianceService {
    
    public Uni<ConsentResult> validateUserConsent(String userId, DataProcessingPurpose purpose) {
        return consentRepository.findActiveConsent(userId, purpose)
            .map(consent -> {
                if (consent == null) {
                    return ConsentResult.missing("No consent found for purpose: " + purpose);
                }
                
                if (consent.isExpired()) {
                    return ConsentResult.expired("Consent expired on: " + consent.getExpirationDate());
                }
                
                if (!consent.covers(purpose)) {
                    return ConsentResult.insufficient("Consent does not cover purpose: " + purpose);
                }
                
                return ConsentResult.valid(consent);
            });
    }
    
    public Uni<DataExportResult> exportUserData(String userId) {
        return Uni.combine().all().unis(
            accountService.getUserAccounts(userId),
            transactionService.getUserTransactions(userId),
            personalDataService.getUserPersonalData(userId),
            consentService.getUserConsents(userId)
        ).asTuple()
        .map(tuple -> {
            UserDataExport export = UserDataExport.builder()
                .userId(userId)
                .accounts(tuple.getItem1())
                .transactions(tuple.getItem2())
                .personalData(tuple.getItem3())
                .consents(tuple.getItem4())
                .exportDate(Instant.now())
                .build();
                
            return DataExportResult.success(export);
        });
    }
    
    public Uni<DataDeletionResult> deleteUserData(String userId, DeletionRequest request) {
        // LGPD right to erasure implementation
        return validateDeletionRequest(request)
            .flatMap(validation -> {
                if (!validation.isValid()) {
                    return Uni.createFrom().item(DataDeletionResult.rejected(validation.getReason()));
                }
                
                return performDataDeletion(userId, request.getDataTypes())
                    .map(deletion -> DataDeletionResult.completed(deletion.getDeletedItems()));
            });
    }
    
    private Uni<DeletionValidation> validateDeletionRequest(DeletionRequest request) {
        return Uni.createFrom().item(() -> {
            // Cannot delete data required for legal compliance
            if (request.getDataTypes().contains(DataType.TRANSACTION_HISTORY)) {
                return DeletionValidation.invalid("Transaction history must be retained for regulatory compliance");
            }
            
            // Cannot delete data during active investigations
            if (hasActiveInvestigation(request.getUserId())) {
                return DeletionValidation.invalid("Data deletion blocked due to active investigation");
            }
            
            return DeletionValidation.valid();
        });
    }
}
```

#### **BACEN Compliance and Reporting**
```java
@ApplicationScoped
public class BACENComplianceService {
    
    public Uni<ComplianceReport> generateBACENReport(ReportingPeriod period) {
        return Uni.combine().all().unis(
            getHighValueTransactions(period),
            getInternationalTransactions(period),
            getCashTransactions(period),
            getSuspiciousActivities(period)
        ).asTuple()
        .map(tuple -> BACENReport.builder()
            .reportingPeriod(period)
            .institutionCode(INSTITUTION_CODE)
            .highValueTransactions(tuple.getItem1())
            .internationalTransactions(tuple.getItem2())
            .cashTransactions(tuple.getItem3())
            .suspiciousActivities(tuple.getItem4())
            .generatedAt(Instant.now())
            .build()
        )
        .flatMap(this::submitToBACEN);
    }
    
    private Uni<List<Transaction>> getHighValueTransactions(ReportingPeriod period) {
        return transactionRepository.findByAmountGreaterThan(
            BACEN_HIGH_VALUE_THRESHOLD,
            period.getStartDate(),
            period.getEndDate()
        );
    }
    
    private Uni<BACENReport> submitToBACEN(BACENReport report) {
        return bacenClient.submitReport(report)
            .map(submission -> report.withSubmissionId(submission.getId()))
            .onFailure().invoke(ex -> 
                auditService.logBACENSubmissionFailure(report, ex)
            )
            .onFailure().recoverWithUni(ex -> 
                // Store for retry
                reportRetryService.scheduleRetry(report)
                    .map(retry -> report.withRetryScheduled(retry.getScheduledTime()))
            );
    }
    
    // PIX-specific BACEN reporting
    public Uni<PIXReport> generatePIXReport(ReportingPeriod period) {
        return pixTransactionRepository.findByPeriod(period.getStartDate(), period.getEndDate())
            .map(transactions -> PIXReport.builder()
                .reportingPeriod(period)
                .totalTransactions(transactions.size())
                .totalValue(calculateTotalValue(transactions))
                .averageProcessingTime(calculateAverageProcessingTime(transactions))
                .failureRate(calculateFailureRate(transactions))
                .transactions(transactions)
                .build()
            )
            .flatMap(this::submitPIXReportToBACEN);
    }
}
```

---

### **Lesson 9.4: Performance Optimization and Scaling (90 min)**
*Optimizing financial systems for high performance and horizontal scaling*

#### **Database Performance Optimization**
```java
@ApplicationScoped
public class DatabaseOptimizationService {
    
    @Inject
    @ConfigProperty(name = "database.connection.pool.size")
    int connectionPoolSize;
    
    @Inject
    @ConfigProperty(name = "database.query.timeout")
    Duration queryTimeout;
    
    // Connection pool optimization for financial workloads
    @Produces
    @ApplicationScoped
    public HikariConfig createHikariConfig() {
        HikariConfig config = new HikariConfig();
        
        // Financial systems require reliable connections
        config.setMaximumPoolSize(connectionPoolSize);
        config.setMinimumIdle(connectionPoolSize / 2);
        config.setConnectionTimeout(30000); // 30 seconds
        config.setIdleTimeout(600000); // 10 minutes
        config.setMaxLifetime(1800000); // 30 minutes
        config.setLeakDetectionThreshold(60000); // 1 minute
        
        // Performance optimizations
        config.addDataSourceProperty("cachePrepStmts", "true");
        config.addDataSourceProperty("prepStmtCacheSize", "250");
        config.addDataSourceProperty("prepStmtCacheSqlLimit", "2048");
        config.addDataSourceProperty("useServerPrepStmts", "true");
        
        return config;
    }
    
    // Batch processing for high-volume operations
    public Uni<BatchResult> processBatchTransactions(List<Transaction> transactions) {
        return Uni.createFrom().item(() -> {
            // Process in optimal batch sizes
            int batchSize = calculateOptimalBatchSize(transactions.size());
            List<List<Transaction>> batches = partition(transactions, batchSize);
            
            return batches;
        })
        .flatMap(batches -> 
            Multi.createFrom().iterable(batches)
                .onItem().transformToUniAndMerge(batch -> 
                    processBatch(batch), 
                    3 // Max 3 concurrent batches
                )
                .collect().asList()
                .map(BatchResult::combine)
        );
    }
    
    private int calculateOptimalBatchSize(int totalTransactions) {
        // Optimize batch size based on system resources and transaction volume
        if (totalTransactions < 100) return totalTransactions;
        if (totalTransactions < 1000) return 50;
        if (totalTransactions < 10000) return 100;
        return 200;
    }
}
```

#### **Caching Strategies for Financial Data**
```java
@ApplicationScoped
public class FinancialCachingService {
    
    @Inject
    @CacheName("account-balances")
    Cache accountBalanceCache;
    
    @Inject
    @CacheName("exchange-rates")
    Cache exchangeRateCache;
    
    @Inject
    @CacheName("user-limits")
    Cache userLimitsCache;
    
    // Cache account balances with short TTL for consistency
    public Uni<Money> getCachedBalance(String accountId) {
        return Uni.createFrom().completionStage(
            accountBalanceCache.get(accountId, key -> 
                accountService.getCurrentBalance(accountId)
                    .map(Money::toString)
                    .await().atMost(Duration.ofSeconds(5))
            )
        )
        .map(Money::parse)
        .onFailure().recoverWithUni(ex -> {
            // Fallback to direct database query
            log.warn("Cache miss for account balance: {}", accountId, ex);
            return accountService.getCurrentBalance(accountId);
        });
    }
    
    // Cache exchange rates with longer TTL
    public Uni<ExchangeRate> getCachedExchangeRate(Currency from, Currency to) {
        String cacheKey = from.getCurrencyCode() + "-" + to.getCurrencyCode();
        
        return Uni.createFrom().completionStage(
            exchangeRateCache.get(cacheKey, key -> 
                exchangeRateService.getCurrentRate(from, to)
                    .await().atMost(Duration.ofSeconds(10))
            )
        )
        .onFailure().recoverWithUni(ex -> {
            // Fallback to last known rate
            log.warn("Exchange rate cache miss: {}", cacheKey, ex);
            return exchangeRateService.getLastKnownRate(from, to);
        });
    }
    
    // Invalidate cache on balance updates
    @ConsumeEvent("balance-updated")
    public Uni<Void> invalidateBalanceCache(BalanceUpdateEvent event) {
        return Uni.createFrom().completionStage(
            accountBalanceCache.invalidate(event.getAccountId())
        );
    }
}
```

#### **Horizontal Scaling Strategies**
```java
@ApplicationScoped
public class ScalingService {
    
    @Inject
    @ConfigProperty(name = "scaling.metrics.cpu.threshold")
    double cpuThreshold;
    
    @Inject
    @ConfigProperty(name = "scaling.metrics.memory.threshold")
    double memoryThreshold;
    
    public Uni<ScalingDecision> evaluateScalingNeeds() {
        return Uni.combine().all().unis(
            getCurrentCPUUsage(),
            getCurrentMemoryUsage(),
            getCurrentTransactionVolume(),
            getCurrentResponseTime()
        ).asTuple()
        .map(metrics -> {
            double cpu = metrics.getItem1();
            double memory = metrics.getItem2();
            int volume = metrics.getItem3();
            Duration responseTime = metrics.getItem4();
            
            if (cpu > cpuThreshold || memory > memoryThreshold) {
                return ScalingDecision.scaleUp("High resource usage detected");
            }
            
            if (responseTime.toMillis() > 1000) { // 1 second SLA
                return ScalingDecision.scaleUp("Response time SLA breach");
            }
            
            if (volume > getVolumeThreshold()) {
                return ScalingDecision.scaleUp("High transaction volume");
            }
            
            // Scale down during low usage periods
            if (cpu < 0.3 && memory < 0.3 && volume < getVolumeThreshold() * 0.3) {
                return ScalingDecision.scaleDown("Low resource usage");
            }
            
            return ScalingDecision.maintain("Metrics within normal range");
        });
    }
    
    // Geographic scaling for Brazilian financial services
    public Uni<RegionalScalingPlan> planRegionalScaling() {
        return Multi.createFrom().iterable(BRAZILIAN_REGIONS)
            .onItem().transformToUniAndMerge(region -> 
                analyzeRegionalMetrics(region)
                    .map(metrics -> RegionalScalingDecision.from(region, metrics))
            )
            .collect().asList()
            .map(RegionalScalingPlan::new);
    }
    
    private Uni<RegionalMetrics> analyzeRegionalMetrics(BrazilianRegion region) {
        return Uni.combine().all().unis(
            getRegionalTransactionVolume(region),
            getRegionalLatency(region),
            getRegionalErrorRate(region)
        ).asTuple()
        .map(tuple -> new RegionalMetrics(
            region,
            tuple.getItem1(), // volume
            tuple.getItem2(), // latency
            tuple.getItem3()  // error rate
        ));
    }
}
```

---

## 💻 **Hands-on Exercises**

### **Exercise 9.1: Production Deployment Pipeline**
**Duration**: 4 hours | **Difficulty**: ⭐⭐⭐⭐☆

Build a complete production deployment pipeline:
- Containerized financial application
- Kubernetes deployment with zero-downtime
- Health checks and monitoring integration
- Blue-green deployment strategy

### **Exercise 9.2: Comprehensive Monitoring System**
**Duration**: 5 hours | **Difficulty**: ⭐⭐⭐⭐⭐

Implement end-to-end monitoring and observability:
- Financial metrics collection and dashboards
- Distributed tracing for transaction flows
- Alerting rules and escalation procedures
- Performance optimization based on metrics

### **Exercise 9.3: Security and Compliance Framework**
**Duration**: 6 hours | **Difficulty**: ⭐⭐⭐⭐⭐

Create a complete security and compliance system:
- Data encryption and PII protection
- LGPD compliance implementation
- BACEN regulatory reporting
- Security monitoring and incident response

---

## 🇧🇷 **Brazilian Production Requirements**

### **BACEN Production Standards**
```java
@ApplicationScoped
public class BACENProductionCompliance {
    
    // BACEN requires 99.5% uptime for financial services
    public Uni<UptimeReport> generateUptimeReport() {
        return systemMetrics.calculateUptime(Duration.ofDays(30))
            .map(uptime -> {
                if (uptime < 0.995) {
                    return UptimeReport.nonCompliant(uptime, "Below BACEN 99.5% requirement");
                }
                return UptimeReport.compliant(uptime);
            });
    }
}
```

### **PIX Production Requirements**
```java
@ApplicationScoped
public class PIXProductionService {
    
    // PIX requires 10-second maximum processing time
    @Timed(name = "pix_processing_time", description = "PIX processing time")
    public Uni<PIXResult> processPIXProduction(PIXRequest request) {
        return processPIXRequest(request)
            .ifNoItem().after(Duration.ofSeconds(8)) // 2-second buffer
            .failWith(() -> new PIXTimeoutException("PIX processing timeout"))
            .onFailure().invoke(ex -> bacenReporter.reportPIXFailure(request, ex));
    }
}
```

---

## 📊 **Assessment**

### **Production Readiness Review (60 min)**
- Deployment strategy evaluation
- Monitoring and alerting assessment
- Security and compliance audit
- Performance and scaling analysis

### **Capstone Production Deployment (6 hours)**
- Deploy complete financial system to production
- Implement comprehensive monitoring
- Ensure security and compliance
- Demonstrate scalability and resilience

### **Passing Criteria**
- **95%** minimum score on production readiness review
- **Production-grade deployment** meeting all requirements
- **Comprehensive monitoring** with appropriate alerting
- **Full compliance** with Brazilian financial regulations

---

## 📚 **Additional Resources**

### **Required Reading**
- "Site Reliability Engineering" - Google SRE Team
- "Observability Engineering" - Charity Majors
- "Security Engineering" - Ross Anderson

### **Brazilian Compliance**
- BACEN Production System Requirements
- LGPD Technical Implementation Guide
- PIX Operational Guidelines

### **Tools and Platforms**
- Kubernetes production best practices
- Prometheus and Grafana for financial systems
- Security scanning and compliance tools

---

**Ready to deploy world-class financial systems?** 🚀

[Continue to Module 10: Brazilian Financial Context →](../10-brazilian-context/)
