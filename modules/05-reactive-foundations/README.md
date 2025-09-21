# ⚡ Module 05: Reactive Programming for Finance

> **Bridge from traditional blocking code to reactive financial systems**

## 🎯 **Learning Objectives**

By the end of this module, you will:
- ✅ Understand why reactive programming is crucial for financial systems
- ✅ Identify blocking operations that hurt financial system performance
- ✅ Compare reactive libraries (RxJava, Project Reactor, Mutiny)
- ✅ Design reactive financial operations with proper error handling
- ✅ Apply reactive patterns to Brazilian financial use cases

---

## 📚 **Module Content**

### **Lesson 5.1: Why Reactive for Financial Systems? (90 min)**
*Understanding the compelling need for reactive programming in finance*

#### **The Performance Problem in Traditional Financial Systems**
```java
// BLOCKING: Traditional financial operation
@RestController
public class TraditionalTransferController {
    
    @PostMapping("/transfer")
    public ResponseEntity<TransferResult> transfer(@RequestBody TransferRequest request) {
        // Each step blocks the thread
        Account fromAccount = accountService.getAccount(request.getFromAccountId()); // 50ms
        Account toAccount = accountService.getAccount(request.getToAccountId());     // 50ms
        
        fraudService.validateTransfer(request);           // 200ms
        complianceService.checkRegulations(request);      // 150ms
        
        TransferResult result = transferService.execute(request); // 100ms
        
        auditService.logTransfer(result);                 // 50ms
        notificationService.sendConfirmation(result);     // 100ms
        
        // Total: 700ms per request, thread blocked entire time
        return ResponseEntity.ok(result);
    }
}
```

#### **Thread Pool Exhaustion Problem**
```java
// With 200 concurrent requests and 700ms per request:
// - Traditional: Needs 140 threads (700ms * 200 / 1000ms)
// - Each thread uses ~2MB memory = 280MB just for threads!
// - Context switching overhead becomes significant
// - Server becomes unresponsive under load
```

#### **Reactive Solution**
```java
// NON-BLOCKING: Reactive financial operation
@RestController
public class ReactiveTransferController {
    
    @PostMapping("/transfer")
    public Uni<TransferResult> transfer(@RequestBody TransferRequest request) {
        return accountService.getAccount(request.getFromAccountId())
            .flatMap(fromAccount -> 
                accountService.getAccount(request.getToAccountId())
                    .map(toAccount -> Tuple2.of(fromAccount, toAccount))
            )
            .flatMap(accounts -> 
                Uni.combine().all().unis(
                    fraudService.validateTransferAsync(request),
                    complianceService.checkRegulationsAsync(request)
                ).asTuple()
                .map(validations -> accounts)
            )
            .flatMap(accounts -> transferService.executeAsync(request))
            .invoke(result -> {
                // Fire-and-forget operations
                auditService.logTransferAsync(result).subscribe().with(
                    success -> {},
                    failure -> log.error("Audit logging failed", failure)
                );
                notificationService.sendConfirmationAsync(result).subscribe().with(
                    success -> {},
                    failure -> log.error("Notification failed", failure)
                );
            });
        
        // Same 700ms total time, but thread is freed during I/O
        // Can handle 1000+ concurrent requests with just a few threads
    }
}
```

#### **Financial System Scalability Requirements**
- **PIX**: 1000+ transactions per second during peak hours
- **Credit Card Processing**: Sub-second authorization requirements
- **High-Frequency Trading**: Microsecond latency requirements
- **Mobile Banking**: Thousands of concurrent users

---

### **Lesson 5.2: Reactive Streams and Financial Data Flow (90 min)**
*Understanding reactive streams in the context of financial operations*

#### **Core Reactive Concepts**
- **Publisher**: Source of financial data (account updates, transactions)
- **Subscriber**: Consumer of financial events (reporting, notifications)
- **Subscription**: Control flow and backpressure management
- **Processor**: Transformation of financial data streams

#### **Financial Data Streams**
```java
// Real-time account balance updates
public class AccountBalanceStream {
    
    public Multi<BalanceUpdate> getBalanceUpdates(String accountId) {
        return Multi.createFrom().publisher(
            // Connect to database change stream
            databaseChangeStream.filter(change -> 
                change.getTable().equals("accounts") &&
                change.getAccountId().equals(accountId)
            )
        )
        .map(this::toBalanceUpdate)
        .onFailure().retry().atMost(3);
    }
    
    private BalanceUpdate toBalanceUpdate(DatabaseChange change) {
        return new BalanceUpdate(
            change.getAccountId(),
            change.getNewBalance(),
            change.getTimestamp()
        );
    }
}
```

#### **Transaction Processing Pipeline**
```java
// Reactive transaction processing pipeline
@Component
public class TransactionPipeline {
    
    public Multi<ProcessedTransaction> processTransactions(Multi<RawTransaction> transactions) {
        return transactions
            // Validate transactions
            .onItem().transformToUniAndMerge(this::validateTransaction)
            
            // Enrich with account data
            .onItem().transformToUniAndMerge(this::enrichWithAccountData)
            
            // Apply business rules
            .onItem().transformToUniAndMerge(this::applyBusinessRules)
            
            // Persist to database
            .onItem().transformToUniAndMerge(this::persistTransaction)
            
            // Handle errors gracefully
            .onFailure().recoverWithItem(this::createErrorTransaction);
    }
    
    private Uni<ValidatedTransaction> validateTransaction(RawTransaction raw) {
        return Uni.createFrom().item(() -> {
            // Validation logic
            if (raw.getAmount().compareTo(BigDecimal.ZERO) <= 0) {
                throw new InvalidTransactionException("Amount must be positive");
            }
            return new ValidatedTransaction(raw);
        });
    }
}
```

#### **Backpressure in Financial Systems**
```java
// Handling high-volume transaction streams with backpressure
public class HighVolumeTransactionProcessor {
    
    public Multi<TransactionResult> processHighVolumeStream(Multi<Transaction> transactions) {
        return transactions
            // Control processing rate to prevent system overload
            .onOverflow().buffer(1000)  // Buffer up to 1000 transactions
            .onOverflow().drop()        // Drop excess if buffer full
            
            // Process in batches for efficiency
            .group().intoLists().of(100)
            .onItem().transformToUniAndMerge(this::processBatch, 5) // Max 5 concurrent batches
            
            // Flatten batch results back to individual results
            .onItem().disjoint();
    }
    
    private Uni<List<TransactionResult>> processBatch(List<Transaction> batch) {
        return Uni.createFrom().completionStage(() -> 
            CompletableFuture.supplyAsync(() -> {
                // Batch database operations for efficiency
                return databaseService.processBatch(batch);
            })
        );
    }
}
```

---

### **Lesson 5.3: Reactive Library Comparison for Finance (90 min)**
*Choosing the right reactive library for financial applications*

#### **Library Comparison Matrix**

| Feature | RxJava 3 | Project Reactor | Mutiny |
|---------|----------|-----------------|--------|
| **Learning Curve** | Steep | Moderate | Gentle |
| **Performance** | Excellent | Excellent | Excellent |
| **Error Handling** | Complex | Good | Intuitive |
| **Debugging** | Difficult | Moderate | Easy |
| **Quarkus Integration** | Manual | Manual | Native |
| **Financial Use Cases** | Generic | Generic | Optimized |

#### **RxJava Example**
```java
// RxJava - Powerful but complex
public Observable<PaymentResult> processPaymentRx(PaymentRequest request) {
    return Observable.fromCallable(() -> validatePayment(request))
        .flatMap(validation -> 
            Observable.zip(
                getAccountObservable(request.getFromAccount()),
                getAccountObservable(request.getToAccount()),
                (from, to) -> Pair.of(from, to)
            )
        )
        .flatMap(accounts -> executePayment(request, accounts))
        .retry(3)
        .timeout(30, TimeUnit.SECONDS)
        .onErrorReturn(throwable -> PaymentResult.failed(throwable.getMessage()));
}
```

#### **Project Reactor Example**
```java
// Project Reactor - Spring ecosystem standard
public Mono<PaymentResult> processPaymentReactor(PaymentRequest request) {
    return Mono.fromCallable(() -> validatePayment(request))
        .flatMap(validation -> 
            Mono.zip(
                getAccountMono(request.getFromAccount()),
                getAccountMono(request.getToAccount())
            )
        )
        .flatMap(accounts -> executePayment(request, accounts))
        .retry(3)
        .timeout(Duration.ofSeconds(30))
        .onErrorReturn(PaymentResult::failed);
}
```

#### **Mutiny Example (Our Choice)**
```java
// Mutiny - Intuitive and Quarkus-optimized
public Uni<PaymentResult> processPaymentMutiny(PaymentRequest request) {
    return Uni.createFrom().item(() -> validatePayment(request))
        .flatMap(validation -> 
            Uni.combine().all().unis(
                getAccount(request.getFromAccount()),
                getAccount(request.getToAccount())
            ).asTuple()
        )
        .flatMap(accounts -> executePayment(request, accounts))
        .onFailure().retry().atMost(3)
        .ifNoItem().after(Duration.ofSeconds(30)).fail()
        .onFailure().recoverWithItem(throwable -> 
            PaymentResult.failed(throwable.getMessage())
        );
}
```

#### **Why Mutiny for Financial Systems?**
1. **Intuitive API**: Easier to read and maintain financial logic
2. **Better Error Handling**: Clear error recovery patterns
3. **Quarkus Integration**: Native support, better performance
4. **Debugging Support**: Better stack traces and debugging tools
5. **Financial-Friendly**: Designed with business applications in mind

---

### **Lesson 5.4: Reactive Error Handling in Finance (90 min)**
*Building robust error handling for financial operations*

#### **Financial Error Categories**
```java
public enum FinancialErrorType {
    // Business errors - don't retry
    INSUFFICIENT_FUNDS,
    ACCOUNT_FROZEN,
    INVALID_CURRENCY,
    COMPLIANCE_VIOLATION,
    
    // Technical errors - can retry
    DATABASE_TIMEOUT,
    NETWORK_ERROR,
    SERVICE_UNAVAILABLE,
    RATE_LIMIT_EXCEEDED,
    
    // Critical errors - immediate escalation
    FRAUD_DETECTED,
    REGULATORY_BREACH,
    SYSTEM_COMPROMISE
}
```

#### **Comprehensive Error Handling Strategy**
```java
@Service
public class ReactivePaymentService {
    
    public Uni<PaymentResult> processPayment(PaymentRequest request) {
        return validatePaymentRequest(request)
            .flatMap(this::checkAccountStatus)
            .flatMap(this::performFraudCheck)
            .flatMap(this::executePayment)
            .onFailure(InsufficientFundsException.class)
                .recoverWithItem(ex -> PaymentResult.rejected("Insufficient funds"))
            .onFailure(FraudDetectedException.class)
                .invoke(ex -> securityService.alertFraudTeam(request, ex))
                .recoverWithItem(ex -> PaymentResult.blocked("Fraud detected"))
            .onFailure(DatabaseTimeoutException.class)
                .retry().withBackOff(Duration.ofMillis(100), Duration.ofSeconds(5))
                .atMost(3)
            .onFailure(ServiceUnavailableException.class)
                .recoverWithUni(ex -> fallbackPaymentService.processPayment(request))
            .onFailure()
                .invoke(ex -> auditService.logError(request, ex))
                .recoverWithItem(ex -> PaymentResult.failed("System error"));
    }
    
    private Uni<PaymentRequest> validatePaymentRequest(PaymentRequest request) {
        return Uni.createFrom().item(() -> {
            if (request.getAmount().compareTo(BigDecimal.ZERO) <= 0) {
                throw new InvalidAmountException("Amount must be positive");
            }
            if (request.getFromAccount().equals(request.getToAccount())) {
                throw new InvalidAccountException("Cannot transfer to same account");
            }
            return request;
        });
    }
}
```

#### **Brazilian Financial Error Handling**
```java
// PIX-specific error handling
public class PIXErrorHandler {
    
    public Uni<PIXResult> handlePIXErrors(Uni<PIXResult> operation, PIXRequest request) {
        return operation
            .onFailure(PIXKeyNotFoundException.class)
                .recoverWithItem(ex -> PIXResult.rejected("PIX key not found"))
            .onFailure(PIXLimitExceededException.class)
                .recoverWithItem(ex -> PIXResult.rejected("Daily limit exceeded"))
            .onFailure(BACENConnectivityException.class)
                .retry().withBackOff(Duration.ofSeconds(1), Duration.ofSeconds(30))
                .atMost(5)
                .onFailure().invoke(ex -> 
                    alertService.notifyBACENConnectivityIssue(ex)
                )
                .recoverWithItem(ex -> PIXResult.systemError("BACEN connectivity issue"));
    }
}
```

---

## 💻 **Hands-on Exercises**

### **Exercise 5.1: Blocking to Reactive Conversion**
**Duration**: 3 hours | **Difficulty**: ⭐⭐⭐☆☆

Convert a blocking financial service to reactive:
- Identify blocking operations
- Implement reactive alternatives
- Measure performance improvements
- Handle error scenarios reactively

### **Exercise 5.2: Financial Data Stream Processing**
**Duration**: 4 hours | **Difficulty**: ⭐⭐⭐⭐☆

Build a reactive transaction processing pipeline:
- Create transaction data streams
- Implement validation and enrichment
- Handle backpressure appropriately
- Add comprehensive error handling

### **Exercise 5.3: Reactive Financial API**
**Duration**: 5 hours | **Difficulty**: ⭐⭐⭐⭐⭐

Design a complete reactive financial API:
- Multiple reactive endpoints
- Proper error handling strategies
- Performance monitoring
- Brazilian financial compliance

---

## 🇧🇷 **Brazilian Reactive Financial Systems**

### **PIX Real-time Processing**
```java
// PIX requires sub-second processing
@Service
public class ReactivePIXService {
    
    public Uni<PIXResult> processInstantPayment(PIXRequest request) {
        return Uni.createFrom().item(request)
            .flatMap(this::validatePIXKey)
            .flatMap(this::checkPIXLimits)
            .flatMap(this::executeInstantTransfer)
            .ifNoItem().after(Duration.ofSeconds(10))
                .failWith(() -> new PIXTimeoutException("PIX processing timeout"))
            .onFailure().invoke(ex -> 
                bacenReportingService.reportPIXFailure(request, ex)
            );
    }
}
```

### **Open Banking Reactive Integration**
```java
// Handle multiple TPP requests concurrently
@Service
public class ReactiveOpenBankingService {
    
    public Multi<AccountData> getAccountDataForTPPs(List<TPPRequest> requests) {
        return Multi.createFrom().iterable(requests)
            .onItem().transformToUniAndMerge(this::processTPPRequest, 10)
            .onFailure().retry().atMost(2);
    }
    
    private Uni<AccountData> processTPPRequest(TPPRequest request) {
        return validateTPPConsent(request)
            .flatMap(consent -> getAccountData(request.getAccountId()))
            .onFailure().recoverWithItem(ex -> 
                AccountData.error("Data temporarily unavailable")
            );
    }
}
```

---

## 📊 **Assessment**

### **Reactive Concepts Quiz (30 min)**
- Reactive programming fundamentals
- Error handling strategies
- Performance characteristics
- Brazilian financial applications

### **Practical Implementation (2 hours)**
- Convert blocking code to reactive
- Implement proper error handling
- Demonstrate performance improvements
- Apply to Brazilian financial scenarios

### **Passing Criteria**
- **85%** minimum score on concepts quiz
- **Working reactive implementation** with proper patterns
- **Performance improvements** demonstrated
- **Comprehensive error handling** implemented

---

## 📚 **Additional Resources**

### **Required Reading**
- Reactive Manifesto: Core principles
- Mutiny Documentation: Getting started guide
- "Reactive Programming with RxJava" - Tomasz Nurkiewicz

### **Brazilian Context**
- PIX Technical Requirements: Performance specifications
- BACEN Circular 3.978: System availability requirements
- Open Banking Standards: Concurrent access patterns

### **Performance Resources**
- JVM Performance tuning for reactive applications
- Database connection pooling in reactive systems
- Monitoring reactive applications with Micrometer

---

**Ready to embrace reactive programming for finance?** 🚀

[Continue to Module 06: Introduction to Mutiny →](../06-mutiny-intro/)
