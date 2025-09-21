# 🔄 Module 07: Financial Operations with Mutiny

> **Build production-ready financial operations using advanced Mutiny patterns**

## 🎯 **Learning Objectives**

By the end of this module, you will:
- ✅ Implement complex financial operations with advanced Mutiny patterns
- ✅ Build reactive account management systems
- ✅ Design high-performance payment processing pipelines
- ✅ Handle financial data validation and business rules reactively
- ✅ Create resilient financial workflows for Brazilian market requirements

---

## 📚 **Module Content**

### **Lesson 7.1: Reactive Account Operations (90 min)**
*Building comprehensive account management with Mutiny*

#### **Account Lifecycle Management**
```java
@ApplicationScoped
public class ReactiveAccountService {
    
    public Uni<Account> createAccount(CreateAccountRequest request) {
        return validateAccountRequest(request)
            .flatMap(this::checkUserEligibility)
            .flatMap(this::generateAccountNumber)
            .flatMap(accountData -> 
                Uni.combine().all().unis(
                    saveAccount(accountData),
                    createInitialBalance(accountData.getId()),
                    setupAccountLimits(accountData.getId()),
                    registerWithBACEN(accountData) // Brazilian requirement
                ).asTuple()
                .map(tuple -> tuple.getItem1()) // Return the account
            )
            .flatMap(account -> 
                auditService.logAccountCreation(account)
                    .map(audit -> account)
            );
    }
    
    public Uni<Account> updateAccountStatus(String accountId, AccountStatus newStatus) {
        return accountRepository.findById(accountId)
            .flatMap(account -> validateStatusTransition(account.getStatus(), newStatus))
            .flatMap(account -> {
                account.setStatus(newStatus);
                return accountRepository.save(account);
            })
            .flatMap(account -> 
                // Notify relevant services based on status change
                switch (newStatus) {
                    case FROZEN -> notifyFraudTeam(account);
                    case CLOSED -> processAccountClosure(account);
                    case ACTIVE -> enableAccountServices(account);
                    default -> Uni.createFrom().item(account);
                }
            );
    }
    
    private Uni<Account> validateStatusTransition(AccountStatus current, AccountStatus target) {
        return Uni.createFrom().item(() -> {
            if (!isValidTransition(current, target)) {
                throw new InvalidStatusTransitionException(
                    String.format("Cannot transition from %s to %s", current, target)
                );
            }
            return account;
        });
    }
}
```

#### **Balance Management with Concurrency Control**
```java
@ApplicationScoped
public class ReactiveBalanceService {
    
    public Uni<BalanceUpdateResult> updateBalance(String accountId, Money amount, String referenceId) {
        return Uni.createFrom().item(() -> new BalanceUpdateOperation(accountId, amount, referenceId))
            .flatMap(this::acquireBalanceLock)
            .flatMap(this::validateBalanceUpdate)
            .flatMap(this::executeBalanceUpdate)
            .flatMap(this::releaseBalanceLock)
            .onFailure().invoke(ex -> releaseBalanceLockOnError(accountId))
            .onFailure(OptimisticLockException.class)
            .retry().withBackOff(Duration.ofMillis(10), Duration.ofMillis(100))
            .atMost(5);
    }
    
    public Multi<BalanceSnapshot> getBalanceHistory(String accountId, Period period) {
        return Multi.createFrom().range(0, period.getDays())
            .map(daysBack -> LocalDate.now().minusDays(daysBack))
            .onItem().transformToUniAndMerge(date -> 
                balanceHistoryRepository.getBalanceAtDate(accountId, date)
                    .onFailure().recoverWithItem(() -> 
                        BalanceSnapshot.unavailable(accountId, date)
                    )
            )
            .select().where(snapshot -> snapshot.isAvailable());
    }
    
    // Real-time balance streaming
    public Multi<BalanceUpdate> streamBalanceUpdates(String accountId) {
        return Multi.createFrom().publisher(
            balanceUpdatePublisher.getUpdatesFor(accountId)
        )
        .onItem().transform(this::enrichBalanceUpdate)
        .onFailure().retry().indefinitely()
        .onCancellation().invoke(() -> 
            log.info("Balance stream cancelled for account: {}", accountId)
        );
    }
}
```

---

### **Lesson 7.2: Payment Processing Pipelines (90 min)**
*Building high-performance payment processing with reactive patterns*

#### **Payment Validation Pipeline**
```java
@ApplicationScoped
public class ReactivePaymentProcessor {
    
    public Uni<PaymentResult> processPayment(PaymentRequest request) {
        return createPaymentContext(request)
            .flatMap(this::validatePaymentRequest)
            .flatMap(this::performFraudCheck)
            .flatMap(this::checkAccountLimits)
            .flatMap(this::validateBusinessRules)
            .flatMap(this::executePayment)
            .flatMap(this::recordTransaction)
            .flatMap(this::sendNotifications)
            .onFailure().invoke(ex -> auditFailedPayment(request, ex))
            .onFailure().recoverWithUni(ex -> handlePaymentFailure(request, ex));
    }
    
    private Uni<PaymentContext> validatePaymentRequest(PaymentContext context) {
        return Uni.createFrom().item(() -> {
            PaymentRequest request = context.getRequest();
            
            // Basic validation
            if (request.getAmount().compareTo(BigDecimal.ZERO) <= 0) {
                throw new InvalidPaymentException("Amount must be positive");
            }
            
            if (request.getSourceAccountId().equals(request.getDestinationAccountId())) {
                throw new InvalidPaymentException("Source and destination cannot be the same");
            }
            
            // Currency validation
            if (!supportedCurrencies.contains(request.getCurrency())) {
                throw new UnsupportedCurrencyException("Currency not supported: " + request.getCurrency());
            }
            
            return context.withValidation(ValidationResult.passed());
        });
    }
    
    private Uni<PaymentContext> performFraudCheck(PaymentContext context) {
        return fraudDetectionService.analyzePayment(context.getRequest())
            .map(fraudResult -> {
                if (fraudResult.isSuspicious()) {
                    throw new FraudDetectedException("Payment flagged as suspicious");
                }
                return context.withFraudCheck(fraudResult);
            })
            .ifNoItem().after(Duration.ofSeconds(5))
            .recoverWithItem(() -> {
                // If fraud service is slow, proceed with basic checks
                log.warn("Fraud service timeout, using basic validation");
                return context.withFraudCheck(FraudResult.basicValidation());
            });
    }
}
```

#### **Batch Payment Processing**
```java
@ApplicationScoped
public class BatchPaymentProcessor {
    
    public Multi<BatchPaymentResult> processBatchPayments(List<PaymentRequest> requests) {
        return Multi.createFrom().iterable(requests)
            .group().intoLists().of(50) // Process in batches of 50
            .onItem().transformToUniAndMerge(batch -> 
                processBatch(batch), 
                3 // Max 3 concurrent batches
            )
            .onItem().disjoint(); // Flatten batch results
    }
    
    private Uni<List<BatchPaymentResult>> processBatch(List<PaymentRequest> batch) {
        return Uni.createFrom().item(batch)
            .flatMap(this::validateBatch)
            .flatMap(this::executeBatchTransaction)
            .onFailure().recoverWithUni(ex -> 
                // If batch fails, process individually
                processIndividually(batch)
            );
    }
    
    private Uni<List<BatchPaymentResult>> processIndividually(List<PaymentRequest> requests) {
        return Multi.createFrom().iterable(requests)
            .onItem().transformToUniAndMerge(request -> 
                paymentProcessor.processPayment(request)
                    .map(result -> BatchPaymentResult.fromPaymentResult(result))
                    .onFailure().recoverWithItem(ex -> 
                        BatchPaymentResult.failed(request.getId(), ex.getMessage())
                    )
            )
            .collect().asList();
    }
}
```

#### **PIX Instant Payment Processing**
```java
@ApplicationScoped
public class PIXPaymentProcessor {
    
    public Uni<PIXResult> processInstantPayment(PIXRequest request) {
        return createPIXContext(request)
            .flatMap(this::validatePIXKey)
            .flatMap(this::checkPIXLimits)
            .flatMap(this::executeInstantTransfer)
            .flatMap(this::notifyPIXParticipants)
            .flatMap(this::reportToBACEN)
            .ifNoItem().after(Duration.ofSeconds(10))
            .failWith(() -> new PIXTimeoutException("PIX processing exceeded 10 seconds"))
            .onFailure().invoke(ex -> handlePIXFailure(request, ex));
    }
    
    private Uni<PIXContext> validatePIXKey(PIXContext context) {
        return pixKeyService.resolveKey(context.getRequest().getDestinationKey())
            .map(resolvedKey -> {
                if (!resolvedKey.isActive()) {
                    throw new PIXKeyInactiveException("Destination PIX key is inactive");
                }
                return context.withResolvedKey(resolvedKey);
            });
    }
    
    private Uni<PIXContext> executeInstantTransfer(PIXContext context) {
        return Uni.combine().all().unis(
            debitSourceAccount(context),
            creditDestinationAccount(context),
            createPIXTransaction(context)
        ).asTuple()
        .map(tuple -> context.withTransferResult(tuple.getItem3()));
    }
    
    // PIX requires immediate settlement
    private Uni<TransferResult> debitSourceAccount(PIXContext context) {
        return accountService.debitAccount(
            context.getSourceAccountId(),
            context.getAmount(),
            context.getEndToEndId()
        )
        .ifNoItem().after(Duration.ofSeconds(5))
        .failWith(() -> new PIXProcessingException("Source account debit timeout"));
    }
}
```

---

### **Lesson 7.3: Financial Data Validation and Business Rules (90 min)**
*Implementing complex financial validation with reactive patterns*

#### **Reactive Validation Framework**
```java
@ApplicationScoped
public class ReactiveValidationService {
    
    public Uni<ValidationResult> validateFinancialOperation(FinancialOperation operation) {
        return Uni.combine().all().unis(
            validateAmount(operation.getAmount()),
            validateAccounts(operation.getSourceAccountId(), operation.getDestinationAccountId()),
            validateLimits(operation),
            validateComplianceRules(operation),
            validateBusinessHours(operation)
        ).asTuple()
        .map(this::combineValidationResults);
    }
    
    private Uni<ValidationResult> validateAmount(Money amount) {
        return Uni.createFrom().item(() -> {
            if (amount.getAmount().compareTo(BigDecimal.ZERO) <= 0) {
                return ValidationResult.failed("Amount must be positive");
            }
            
            if (amount.getAmount().compareTo(MAX_TRANSACTION_AMOUNT) > 0) {
                return ValidationResult.failed("Amount exceeds maximum limit");
            }
            
            // Check for suspicious round numbers (potential money laundering)
            if (isRoundNumber(amount.getAmount()) && amount.getAmount().compareTo(SUSPICIOUS_THRESHOLD) > 0) {
                return ValidationResult.warning("Large round number transaction flagged for review");
            }
            
            return ValidationResult.passed();
        });
    }
    
    private Uni<ValidationResult> validateLimits(FinancialOperation operation) {
        return limitService.checkDailyLimit(operation.getSourceAccountId(), operation.getAmount())
            .flatMap(dailyCheck -> 
                limitService.checkMonthlyLimit(operation.getSourceAccountId(), operation.getAmount())
                    .map(monthlyCheck -> ValidationResult.combine(dailyCheck, monthlyCheck))
            );
    }
    
    private Uni<ValidationResult> validateComplianceRules(FinancialOperation operation) {
        return Multi.createFrom().iterable(complianceRules)
            .onItem().transformToUniAndMerge(rule -> 
                rule.validate(operation)
                    .onFailure().recoverWithItem(ex -> 
                        ValidationResult.failed("Compliance check failed: " + ex.getMessage())
                    )
            )
            .collect().asList()
            .map(results -> ValidationResult.combineAll(results));
    }
}
```

#### **Brazilian Compliance Validation**
```java
@ApplicationScoped
public class BrazilianComplianceValidator {
    
    public Uni<ComplianceResult> validateBrazilianRegulations(FinancialOperation operation) {
        return Uni.combine().all().unis(
            validateBACENRequirements(operation),
            validateLGPDCompliance(operation),
            validatePIXRegulations(operation),
            validateOpenBankingRules(operation)
        ).asTuple()
        .map(this::combineComplianceResults);
    }
    
    private Uni<ComplianceResult> validateBACENRequirements(FinancialOperation operation) {
        return Uni.createFrom().item(() -> {
            // BACEN Circular 3.978 - Operational Risk Management
            if (operation.getAmount().compareTo(BACEN_REPORTING_THRESHOLD) > 0) {
                // High-value transactions require additional reporting
                return ComplianceResult.requiresReporting("BACEN high-value transaction");
            }
            
            // Check for structured transactions (potential evasion)
            if (isStructuredTransaction(operation)) {
                return ComplianceResult.suspicious("Potential transaction structuring detected");
            }
            
            return ComplianceResult.compliant();
        });
    }
    
    private Uni<ComplianceResult> validatePIXRegulations(FinancialOperation operation) {
        if (operation.getType() != OperationType.PIX) {
            return Uni.createFrom().item(ComplianceResult.notApplicable());
        }
        
        return pixRegulationService.validatePIXOperation(operation)
            .map(result -> {
                if (!result.isCompliant()) {
                    return ComplianceResult.violation("PIX regulation violation: " + result.getReason());
                }
                return ComplianceResult.compliant();
            });
    }
    
    // LGPD (Lei Geral de Proteção de Dados) compliance
    private Uni<ComplianceResult> validateLGPDCompliance(FinancialOperation operation) {
        return consentService.checkUserConsent(operation.getUserId(), operation.getType())
            .map(consent -> {
                if (!consent.isValid()) {
                    return ComplianceResult.violation("LGPD: Invalid or expired consent");
                }
                
                if (!consent.coversOperation(operation)) {
                    return ComplianceResult.violation("LGPD: Operation not covered by consent");
                }
                
                return ComplianceResult.compliant();
            });
    }
}
```

#### **Real-time Risk Assessment**
```java
@ApplicationScoped
public class ReactiveRiskAssessment {
    
    public Uni<RiskScore> assessTransactionRisk(FinancialOperation operation) {
        return Uni.combine().all().unis(
            analyzeTransactionPattern(operation),
            checkAccountHistory(operation.getSourceAccountId()),
            evaluateGeolocation(operation),
            assessDeviceFingerprint(operation),
            checkExternalRiskSources(operation)
        ).asTuple()
        .map(this::calculateCompositeRiskScore)
        .onFailure().recoverWithItem(ex -> {
            log.error("Risk assessment failed, using conservative score", ex);
            return RiskScore.high("Risk assessment service unavailable");
        });
    }
    
    private Uni<PatternRisk> analyzeTransactionPattern(FinancialOperation operation) {
        return transactionHistoryService.getRecentTransactions(operation.getSourceAccountId())
            .map(history -> {
                // Analyze for suspicious patterns
                if (hasVelocityAnomaly(history, operation)) {
                    return PatternRisk.high("Unusual transaction velocity");
                }
                
                if (hasAmountAnomaly(history, operation)) {
                    return PatternRisk.medium("Unusual transaction amount");
                }
                
                if (hasTimeAnomaly(history, operation)) {
                    return PatternRisk.medium("Unusual transaction time");
                }
                
                return PatternRisk.low("Normal transaction pattern");
            });
    }
    
    private Uni<GeolocationRisk> evaluateGeolocation(FinancialOperation operation) {
        return geolocationService.analyzeLocation(operation.getSourceIP())
            .map(location -> {
                if (location.isHighRiskCountry()) {
                    return GeolocationRisk.high("Transaction from high-risk country");
                }
                
                if (location.isDifferentFromUsualLocation(operation.getUserId())) {
                    return GeolocationRisk.medium("Transaction from unusual location");
                }
                
                return GeolocationRisk.low("Normal location");
            })
            .ifNoItem().after(Duration.ofSeconds(2))
            .recoverWithItem(GeolocationRisk.unknown("Geolocation service unavailable"));
    }
}
```

---

### **Lesson 7.4: Error Handling and Recovery Strategies (90 min)**
*Building resilient financial operations with comprehensive error handling*

#### **Financial Error Classification and Handling**
```java
@ApplicationScoped
public class FinancialErrorHandler {
    
    public <T> Uni<T> handleFinancialOperation(Uni<T> operation, OperationContext context) {
        return operation
            // Business logic errors - don't retry
            .onFailure(InsufficientFundsException.class)
            .recoverWithUni(ex -> handleInsufficientFunds(context, ex))
            
            .onFailure(AccountFrozenException.class)
            .recoverWithUni(ex -> handleFrozenAccount(context, ex))
            
            .onFailure(ComplianceViolationException.class)
            .invoke(ex -> reportComplianceViolation(context, ex))
            .recoverWithUni(ex -> handleComplianceViolation(context, ex))
            
            // Technical errors - retry with backoff
            .onFailure(DatabaseTimeoutException.class)
            .retry().withBackOff(Duration.ofMillis(100), Duration.ofSeconds(5))
            .atMost(3)
            
            .onFailure(NetworkException.class)
            .retry().withBackOff(Duration.ofMillis(200), Duration.ofSeconds(10))
            .atMost(5)
            
            // Critical errors - immediate escalation
            .onFailure(FraudDetectedException.class)
            .invoke(ex -> escalateToSecurityTeam(context, ex))
            .recoverWithUni(ex -> handleFraudDetection(context, ex))
            
            // Fallback for any unhandled errors
            .onFailure()
            .invoke(ex -> logUnhandledError(context, ex))
            .recoverWithUni(ex -> handleGenericError(context, ex));
    }
    
    private Uni<PaymentResult> handleInsufficientFunds(OperationContext context, InsufficientFundsException ex) {
        return notificationService.notifyInsufficientFunds(context.getUserId())
            .map(notification -> PaymentResult.rejected("Insufficient funds"))
            .onFailure().recoverWithItem(PaymentResult.rejected("Insufficient funds"));
    }
    
    private Uni<PaymentResult> handleFraudDetection(OperationContext context, FraudDetectedException ex) {
        return Uni.combine().all().unis(
            freezeAccount(context.getAccountId()),
            notifySecurityTeam(context, ex),
            createFraudCase(context, ex)
        ).asTuple()
        .map(tuple -> PaymentResult.blocked("Transaction blocked due to fraud detection"));
    }
}
```

#### **Circuit Breaker for Financial Services**
```java
@ApplicationScoped
public class FinancialCircuitBreaker {
    
    private final Map<String, CircuitBreakerState> circuitStates = new ConcurrentHashMap<>();
    
    public <T> Uni<T> executeWithCircuitBreaker(String serviceName, Supplier<Uni<T>> operation, Supplier<Uni<T>> fallback) {
        CircuitBreakerState state = circuitStates.computeIfAbsent(serviceName, 
            k -> new CircuitBreakerState());
        
        if (state.isOpen()) {
            if (state.shouldAttemptReset()) {
                state.setHalfOpen();
            } else {
                return fallback.get();
            }
        }
        
        return operation.get()
            .invoke(result -> state.recordSuccess())
            .onFailure().invoke(ex -> {
                state.recordFailure();
                if (state.shouldOpen()) {
                    state.setOpen();
                    alertService.notifyCircuitBreakerOpen(serviceName);
                }
            })
            .onFailure().recoverWithUni(ex -> {
                if (state.isOpen()) {
                    return fallback.get();
                }
                throw new RuntimeException(ex);
            });
    }
    
    // Example usage for external payment gateway
    public Uni<PaymentResult> processExternalPayment(PaymentRequest request) {
        return executeWithCircuitBreaker(
            "external-payment-gateway",
            () -> externalGateway.processPayment(request),
            () -> fallbackPaymentProcessor.processPayment(request)
        );
    }
}
```

#### **Compensation Patterns for Financial Transactions**
```java
@ApplicationScoped
public class FinancialCompensationService {
    
    public Uni<CompensationResult> executeCompensatableTransaction(CompensatableOperation operation) {
        return operation.execute()
            .onFailure().recoverWithUni(ex -> 
                compensateTransaction(operation, ex)
            );
    }
    
    private Uni<CompensationResult> compensateTransaction(CompensatableOperation operation, Throwable failure) {
        return Multi.createFrom().iterable(operation.getCompensationSteps())
            .onItem().transformToUniAndMerge(step -> 
                executeCompensationStep(step)
                    .onFailure().recoverWithItem(ex -> {
                        log.error("Compensation step failed: {}", step, ex);
                        return CompensationStepResult.failed(step, ex);
                    })
            )
            .collect().asList()
            .map(results -> CompensationResult.from(results, failure));
    }
    
    // Example: Transfer with compensation
    public Uni<TransferResult> executeCompensatableTransfer(TransferRequest request) {
        CompensatableTransfer transfer = new CompensatableTransfer(request);
        
        return transfer.debitSourceAccount()
            .flatMap(debitResult -> 
                transfer.creditDestinationAccount()
                    .onFailure().recoverWithUni(ex -> 
                        // Compensate by reversing the debit
                        transfer.reverseDebit(debitResult)
                            .map(reversal -> {
                                throw new TransferFailedException("Credit failed, debit reversed", ex);
                            })
                    )
            )
            .map(creditResult -> TransferResult.success(transfer.getTransactionId()));
    }
}
```

---

## 💻 **Hands-on Exercises**

### **Exercise 7.1: Reactive Account Management**
**Duration**: 4 hours | **Difficulty**: ⭐⭐⭐⭐☆

Build a complete reactive account management system:
- Account creation and lifecycle management
- Balance operations with concurrency control
- Real-time balance streaming
- Comprehensive error handling

### **Exercise 7.2: Payment Processing Pipeline**
**Duration**: 5 hours | **Difficulty**: ⭐⭐⭐⭐⭐

Implement a production-ready payment processing pipeline:
- Multi-step validation and fraud detection
- Batch payment processing
- PIX instant payment support
- Circuit breaker and compensation patterns

### **Exercise 7.3: Brazilian Financial Compliance System**
**Duration**: 6 hours | **Difficulty**: ⭐⭐⭐⭐⭐

Create a comprehensive compliance and risk system:
- BACEN, LGPD, and PIX regulation validation
- Real-time risk assessment
- Automated compliance reporting
- Error handling and escalation procedures

---

## 🇧🇷 **Brazilian Financial Operations**

### **Complete PIX Implementation**
```java
@ApplicationScoped
public class CompletePIXService {
    
    public Uni<PIXResult> processCompleteTransaction(PIXRequest request) {
        return createPIXTransaction(request)
            .flatMap(this::validateWithBACEN)
            .flatMap(this::executeInstantSettlement)
            .flatMap(this::updatePIXDirectory)
            .flatMap(this::generateReceipt)
            .flatMap(this::reportToBACEN)
            .onFailure().invoke(ex -> handlePIXFailure(request, ex));
    }
}
```

### **Open Banking Reactive Operations**
```java
@ApplicationScoped
public class ReactiveOpenBankingService {
    
    public Multi<AccountData> processMultipleTPPRequests(List<TPPRequest> requests) {
        return Multi.createFrom().iterable(requests)
            .onItem().transformToUniAndMerge(request -> 
                validateTPPConsent(request)
                    .flatMap(consent -> getAccountData(request))
                    .onFailure().recoverWithItem(ex -> 
                        AccountData.error(request.getAccountId(), ex.getMessage())
                    ),
                10 // Max concurrent TPP requests
            );
    }
}
```

---

## 📊 **Assessment**

### **Advanced Operations Quiz (45 min)**
- Complex workflow design
- Error handling strategies
- Performance optimization
- Brazilian compliance requirements

### **Capstone Implementation (4 hours)**
- Build complete financial operation system
- Implement all patterns and practices
- Handle real-world scenarios
- Demonstrate production readiness

### **Passing Criteria**
- **90%** minimum score on advanced quiz
- **Production-quality implementation** with all requirements
- **Comprehensive testing** including failure scenarios
- **Performance benchmarks** meeting financial industry standards

---

## 📚 **Additional Resources**

### **Required Reading**
- "Reactive Programming in Practice" - Advanced patterns
- "Financial System Architecture" - Industry best practices
- Mutiny Advanced Documentation

### **Brazilian Context**
- PIX Complete Technical Specification
- BACEN Operational Guidelines
- Open Banking Implementation Standards

### **Performance and Monitoring**
- Reactive system performance tuning
- Financial system monitoring best practices
- SLA management for financial operations

---

**Ready to build world-class financial operations?** 🚀

[Continue to Module 08: Reactive Financial Streams →](../08-reactive-streams/)
