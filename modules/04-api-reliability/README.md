# 🛡️ Module 04: API Reliability Patterns

> **Build bulletproof financial APIs that handle failures gracefully and maintain data integrity**

## 🎯 **Learning Objectives**

By the end of this module, you will:
- ✅ Implement idempotent financial operations
- ✅ Design retry mechanisms with exponential backoff
- ✅ Build circuit breakers for external service failures
- ✅ Handle duplicate requests and prevent double-spending
- ✅ Create resilient APIs for Brazilian financial regulations

---

## 📚 **Module Content**

### **Lesson 4.1: Idempotency in Financial APIs (90 min)**
*Ensuring operations can be safely repeated without side effects*

#### **Core Concepts**
- **Idempotency Keys**: Unique identifiers for operation deduplication
- **Natural vs Artificial Idempotency**: When operations are naturally safe to repeat
- **State Management**: Tracking operation status and results
- **Timeout Handling**: Managing long-running idempotent operations

#### **The Double-Spending Problem**
```java
// DANGEROUS: Non-idempotent transfer
@PostMapping("/transfer")
public ResponseEntity<TransferResult> transfer(@RequestBody TransferRequest request) {
    // If client retries due to network timeout, money could be transferred twice!
    Account fromAccount = accountService.getAccount(request.getFromAccountId());
    Account toAccount = accountService.getAccount(request.getToAccountId());
    
    fromAccount.debit(request.getAmount());
    toAccount.credit(request.getAmount());
    
    return ResponseEntity.ok(new TransferResult("SUCCESS"));
}
```

#### **Idempotent Transfer Implementation**
```java
@Entity
public class IdempotencyRecord {
    @Id private String idempotencyKey;
    private String operation;
    private String requestHash;
    private String responseBody;
    private OperationStatus status;
    private Instant createdAt;
    private Instant completedAt;
}

@RestController
public class TransferController {
    
    @PostMapping("/transfer")
    public ResponseEntity<TransferResult> transfer(
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @RequestBody TransferRequest request) {
        
        // Check if operation already processed
        Optional<IdempotencyRecord> existing = idempotencyService
            .findByKey(idempotencyKey);
            
        if (existing.isPresent()) {
            IdempotencyRecord record = existing.get();
            
            // Validate request hasn't changed
            if (!record.getRequestHash().equals(hashRequest(request))) {
                throw new IdempotencyConflictException("Request body changed for same key");
            }
            
            // Return cached result if completed
            if (record.getStatus() == OperationStatus.COMPLETED) {
                return ResponseEntity.ok(deserializeResponse(record.getResponseBody()));
            }
            
            // Still processing
            if (record.getStatus() == OperationStatus.PROCESSING) {
                return ResponseEntity.accepted().build();
            }
        }
        
        // Create new idempotency record
        IdempotencyRecord record = idempotencyService.createRecord(
            idempotencyKey, 
            "TRANSFER", 
            hashRequest(request)
        );
        
        try {
            // Process transfer
            TransferResult result = transferService.processTransfer(request);
            
            // Update record with result
            idempotencyService.completeOperation(idempotencyKey, result);
            
            return ResponseEntity.ok(result);
            
        } catch (Exception e) {
            idempotencyService.failOperation(idempotencyKey, e.getMessage());
            throw e;
        }
    }
}
```

#### **Brazilian PIX Idempotency**
```java
// PIX requires idempotency for all payment operations
@Service
public class PIXIdempotencyService {
    
    public PIXPaymentResult processPayment(PIXPaymentRequest request, String endToEndId) {
        // endToEndId serves as natural idempotency key for PIX
        Optional<PIXTransaction> existing = pixRepository.findByEndToEndId(endToEndId);
        
        if (existing.isPresent()) {
            PIXTransaction transaction = existing.get();
            
            // PIX transactions are immutable once created
            if (transaction.getStatus() == PIXStatus.COMPLETED) {
                return PIXPaymentResult.fromTransaction(transaction);
            }
            
            // Check if still processing
            if (transaction.getStatus() == PIXStatus.PROCESSING) {
                return PIXPaymentResult.processing(endToEndId);
            }
        }
        
        // Process new PIX payment
        return createNewPIXPayment(request, endToEndId);
    }
}
```

---

### **Lesson 4.2: Retry Mechanisms and Exponential Backoff (90 min)**
*Handling transient failures without overwhelming failing services*

#### **Core Concepts**
- **Transient vs Permanent Failures**: Which errors should trigger retries
- **Exponential Backoff**: Increasing delays between retry attempts
- **Jitter**: Adding randomness to prevent thundering herd
- **Circuit Breaking**: Stopping retries when service is down

#### **Naive Retry Implementation (Anti-pattern)**
```java
// DANGEROUS: Fixed interval retries without backoff
@Retryable(value = Exception.class, maxAttempts = 5)
public PaymentResult processPayment(PaymentRequest request) {
    // This will hammer the failing service every second
    return externalPaymentService.process(request);
}
```

#### **Proper Retry Implementation**
```java
@Component
public class SmartRetryService {
    
    @Retryable(
        value = {TransientException.class, TimeoutException.class},
        maxAttempts = 5,
        backoff = @Backoff(
            delay = 1000,        // Initial delay: 1 second
            multiplier = 2.0,    // Double delay each time
            maxDelay = 30000,    // Maximum delay: 30 seconds
            random = true        // Add jitter
        )
    )
    public PaymentResult processPaymentWithRetry(PaymentRequest request) {
        try {
            return externalPaymentService.process(request);
        } catch (PaymentServiceException e) {
            // Don't retry business logic errors
            if (e.getErrorCode().equals("INSUFFICIENT_FUNDS")) {
                throw new NonRetryableException(e);
            }
            
            // Retry transient errors
            throw new TransientException("Payment service temporarily unavailable", e);
        }
    }
    
    @Recover
    public PaymentResult recoverFromFailure(TransientException ex, PaymentRequest request) {
        // Fallback after all retries exhausted
        return PaymentResult.failed("Service unavailable after retries");
    }
}
```

#### **Custom Retry Logic for Financial Operations**
```java
@Service
public class FinancialRetryService {
    
    public <T> T executeWithRetry(Supplier<T> operation, RetryPolicy policy) {
        int attempt = 0;
        Exception lastException = null;
        
        while (attempt < policy.getMaxAttempts()) {
            try {
                return operation.get();
            } catch (Exception e) {
                lastException = e;
                attempt++;
                
                if (!isRetryableException(e) || attempt >= policy.getMaxAttempts()) {
                    break;
                }
                
                long delay = calculateDelay(attempt, policy);
                sleepWithJitter(delay);
            }
        }
        
        throw new RetryExhaustedException("Operation failed after " + attempt + " attempts", lastException);
    }
    
    private long calculateDelay(int attempt, RetryPolicy policy) {
        long delay = (long) (policy.getInitialDelay() * Math.pow(policy.getMultiplier(), attempt - 1));
        return Math.min(delay, policy.getMaxDelay());
    }
    
    private void sleepWithJitter(long delay) {
        // Add ±25% jitter to prevent thundering herd
        long jitter = (long) (delay * 0.25 * Math.random());
        long actualDelay = delay + jitter - (delay * 0.125);
        
        try {
            Thread.sleep(actualDelay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Retry interrupted", e);
        }
    }
}
```

---

### **Lesson 4.3: Circuit Breaker Pattern (90 min)**
*Preventing cascading failures and providing graceful degradation*

#### **Core Concepts**
- **Circuit States**: Closed, Open, Half-Open
- **Failure Thresholds**: When to trip the circuit
- **Recovery Strategies**: How to test service recovery
- **Fallback Mechanisms**: Alternative responses when circuit is open

#### **Circuit Breaker Implementation**
```java
@Component
public class CircuitBreaker {
    private final AtomicInteger failureCount = new AtomicInteger(0);
    private final AtomicLong lastFailureTime = new AtomicLong(0);
    private volatile CircuitState state = CircuitState.CLOSED;
    
    private final int failureThreshold;
    private final long recoveryTimeout;
    
    public <T> T execute(Supplier<T> operation, Supplier<T> fallback) {
        if (state == CircuitState.OPEN) {
            if (System.currentTimeMillis() - lastFailureTime.get() > recoveryTimeout) {
                state = CircuitState.HALF_OPEN;
            } else {
                return fallback.get();
            }
        }
        
        try {
            T result = operation.get();
            onSuccess();
            return result;
        } catch (Exception e) {
            onFailure();
            
            if (state == CircuitState.OPEN) {
                return fallback.get();
            }
            
            throw e;
        }
    }
    
    private void onSuccess() {
        failureCount.set(0);
        state = CircuitState.CLOSED;
    }
    
    private void onFailure() {
        int failures = failureCount.incrementAndGet();
        lastFailureTime.set(System.currentTimeMillis());
        
        if (failures >= failureThreshold) {
            state = CircuitState.OPEN;
        }
    }
}
```

#### **Financial Service Circuit Breaker**
```java
@Service
public class PaymentGatewayService {
    private final CircuitBreaker circuitBreaker;
    private final PaymentGatewayClient gatewayClient;
    private final FallbackPaymentService fallbackService;
    
    public PaymentResult processPayment(PaymentRequest request) {
        return circuitBreaker.execute(
            // Primary operation
            () -> gatewayClient.processPayment(request),
            
            // Fallback when circuit is open
            () -> {
                // Log for manual processing
                auditService.logFailedPayment(request, "Gateway circuit open");
                
                // Return appropriate response
                if (request.getAmount().compareTo(CRITICAL_AMOUNT_THRESHOLD) > 0) {
                    // High-value transactions require manual review
                    return PaymentResult.pendingManualReview(request.getId());
                } else {
                    // Try alternative payment method
                    return fallbackService.processPayment(request);
                }
            }
        );
    }
}
```

#### **Brazilian Financial Circuit Breakers**
```java
// Circuit breaker for BACEN connectivity
@Service
public class BACENReportingService {
    
    @CircuitBreaker(name = "bacen-reporting", fallbackMethod = "fallbackReporting")
    public void submitRegulatoryReport(RegulatoryReport report) {
        bacenClient.submitReport(report);
    }
    
    public void fallbackReporting(RegulatoryReport report, Exception ex) {
        // Store report locally for later submission
        localReportStorage.store(report);
        
        // Alert operations team
        alertService.sendAlert("BACEN reporting circuit open", ex);
        
        // Schedule retry
        retryScheduler.scheduleRetry(report, Duration.ofMinutes(15));
    }
}
```

---

### **Lesson 4.4: Graceful Degradation and Fallback Strategies (90 min)**
*Maintaining service availability during partial system failures*

#### **Core Concepts**
- **Service Levels**: Critical vs non-critical functionality
- **Fallback Hierarchies**: Multiple levels of degradation
- **Data Staleness**: Trading freshness for availability
- **User Experience**: Transparent vs visible degradation

#### **Tiered Fallback Strategy**
```java
@Service
public class AccountBalanceService {
    
    public AccountBalance getBalance(String accountId) {
        try {
            // Tier 1: Real-time balance from primary database
            return primaryDatabase.getCurrentBalance(accountId);
            
        } catch (DatabaseException e) {
            try {
                // Tier 2: Slightly stale balance from read replica
                AccountBalance balance = readReplica.getBalance(accountId);
                balance.addWarning("Balance may be slightly outdated");
                return balance;
                
            } catch (DatabaseException e2) {
                try {
                    // Tier 3: Cached balance (could be hours old)
                    AccountBalance cachedBalance = cache.getBalance(accountId);
                    cachedBalance.addWarning("Balance from cache - may be outdated");
                    return cachedBalance;
                    
                } catch (CacheException e3) {
                    // Tier 4: Return last known balance with clear warning
                    return AccountBalance.unavailable(accountId, 
                        "Balance temporarily unavailable");
                }
            }
        }
    }
}
```

#### **Feature Flags for Graceful Degradation**
```java
@Service
public class TransferService {
    
    public TransferResult processTransfer(TransferRequest request) {
        // Check if advanced features are available
        if (featureFlags.isEnabled("REAL_TIME_FRAUD_CHECK")) {
            try {
                fraudService.validateTransfer(request);
            } catch (FraudServiceException e) {
                // Degrade to basic validation if fraud service is down
                basicValidationService.validateTransfer(request);
            }
        }
        
        // Core transfer functionality always available
        return coreTransferService.execute(request);
    }
}
```

---

## 💻 **Hands-on Exercises**

### **Exercise 4.1: Idempotent Payment API**
**Duration**: 3 hours | **Difficulty**: ⭐⭐⭐☆☆

Build an idempotent payment processing API:
- Implement idempotency key handling
- Store operation state and results
- Handle concurrent requests with same key
- Test duplicate request scenarios

### **Exercise 4.2: Resilient External Service Integration**
**Duration**: 4 hours | **Difficulty**: ⭐⭐⭐⭐☆

Create a resilient service integration:
- Implement exponential backoff retry logic
- Add circuit breaker protection
- Build comprehensive fallback strategies
- Test failure and recovery scenarios

### **Exercise 4.3: Production-Ready Financial API**
**Duration**: 5 hours | **Difficulty**: ⭐⭐⭐⭐⭐

Build a complete production-ready financial API:
- Combine all reliability patterns
- Implement monitoring and alerting
- Add comprehensive error handling
- Create operational runbooks

---

## 🇧🇷 **Brazilian Financial API Reliability**

### **PIX Reliability Requirements**
```java
// PIX must be available 99.9% of the time
@Service
public class PIXReliabilityService {
    
    @CircuitBreaker(name = "pix-processing")
    @Retryable(maxAttempts = 3, backoff = @Backoff(delay = 100))
    public PIXResult processInstantPayment(PIXRequest request) {
        // PIX payments must complete within 10 seconds
        return Timeout.of(Duration.ofSeconds(10))
            .execute(() -> pixProcessor.process(request));
    }
    
    public PIXResult fallbackPIXProcessing(PIXRequest request, Exception ex) {
        // Store for manual processing if automated system fails
        manualProcessingQueue.add(request);
        return PIXResult.pendingManualProcessing(request.getEndToEndId());
    }
}
```

### **Open Banking Resilience**
```java
// Third-party provider integration must be resilient
@Service
public class OpenBankingService {
    
    public AccountData getAccountData(String accountId, String tppId) {
        return circuitBreaker.execute(
            () -> {
                // Try primary data source
                return primaryBankingService.getAccountData(accountId);
            },
            () -> {
                // Fallback to cached data with consent validation
                validateTPPConsent(tppId, accountId);
                AccountData cached = cache.getAccountData(accountId);
                cached.addWarning("Data from cache due to service issues");
                return cached;
            }
        );
    }
}
```

---

## 📊 **Assessment**

### **Reliability Design Review (45 min)**
- API reliability pattern analysis
- Error handling strategy evaluation
- Fallback mechanism design review

### **Implementation Challenge (2.5 hours)**
- Build resilient financial API
- Implement all reliability patterns
- Test failure scenarios
- Demonstrate graceful degradation

### **Passing Criteria**
- **90%** minimum score on design review
- **All reliability patterns** correctly implemented
- **Comprehensive testing** of failure scenarios
- **Production-ready** error handling and monitoring

---

## 📚 **Additional Resources**

### **Required Reading**
- Michael Nygard: "Release It!" - Stability patterns
- Sam Newman: "Building Microservices" - Resilience chapter
- Netflix Tech Blog: Circuit Breaker patterns

### **Brazilian Context**
- PIX Technical Requirements: Availability and Performance
- BACEN Circular 3.978: Operational Resilience
- Open Banking Technical Standards: Error Handling

### **Tools and Libraries**
- Resilience4j: Circuit breakers and retry
- Spring Retry: Declarative retry mechanisms
- Micrometer: Metrics and monitoring

---

**Ready to build bulletproof financial APIs?** 🚀

[Continue to Module 05: Reactive Programming for Finance →](../05-reactive-foundations/)
