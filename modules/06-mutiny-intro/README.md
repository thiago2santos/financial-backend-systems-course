# 🚀 Module 06: Introduction to Mutiny

> **Master Mutiny fundamentals with financial system examples**

## 🎯 **Learning Objectives**

By the end of this module, you will:
- ✅ Create and manipulate Uni and Multi types for financial operations
- ✅ Transform financial data using Mutiny operators
- ✅ Compose complex financial workflows with proper error handling
- ✅ Integrate Mutiny with Quarkus for financial applications
- ✅ Apply Mutiny patterns to Brazilian financial use cases

---

## 📚 **Module Content**

### **Lesson 6.1: Mutiny Fundamentals - Uni and Multi (90 min)**
*Understanding the core building blocks of Mutiny*

#### **Uni: Single Async Financial Operations**
```java
// Uni represents a single async result - perfect for financial operations
public class AccountService {
    
    // Creating Unis from various sources
    public Uni<Account> getAccount(String accountId) {
        // From a blocking operation
        return Uni.createFrom().item(() -> 
            accountRepository.findById(accountId)
        );
    }
    
    public Uni<Balance> getAccountBalance(String accountId) {
        // From a CompletableFuture
        return Uni.createFrom().completionStage(() -> 
            balanceService.getBalanceAsync(accountId)
        );
    }
    
    public Uni<ValidationResult> validateAccount(String accountId) {
        // From a supplier with potential failure
        return Uni.createFrom().item(() -> {
            if (accountId == null || accountId.trim().isEmpty()) {
                throw new InvalidAccountException("Account ID cannot be empty");
            }
            return ValidationResult.valid();
        });
    }
    
    // Immediate values for testing or constants
    public Uni<Currency> getBaseCurrency() {
        return Uni.createFrom().item(Currency.getInstance("BRL"));
    }
    
    // Null handling
    public Uni<Account> findOptionalAccount(String accountId) {
        return Uni.createFrom().nullItem(); // Represents absence of value
    }
}
```

#### **Multi: Financial Data Streams**
```java
// Multi represents streams of data - perfect for transaction flows
public class TransactionService {
    
    // Creating Multis from various sources
    public Multi<Transaction> getTransactionHistory(String accountId) {
        // From an iterable
        return Multi.createFrom().iterable(() -> 
            transactionRepository.findByAccountId(accountId)
        );
    }
    
    public Multi<BalanceUpdate> getBalanceUpdates(String accountId) {
        // From a publisher (reactive streams)
        return Multi.createFrom().publisher(
            balanceUpdatePublisher.getUpdatesFor(accountId)
        );
    }
    
    public Multi<Long> generateTransactionIds(int count) {
        // Range generation
        return Multi.createFrom().range(1, count + 1)
            .map(i -> System.currentTimeMillis() + i);
    }
    
    public Multi<PIXNotification> getPIXNotifications() {
        // Periodic emissions (every 5 seconds)
        return Multi.createFrom().ticks().every(Duration.ofSeconds(5))
            .map(tick -> checkForPIXNotifications());
    }
    
    // Infinite streams with backpressure
    public Multi<MarketData> getMarketDataStream() {
        return Multi.createFrom().generator(
            () -> new MarketDataGenerator(),
            (generator, emitter) -> {
                MarketData data = generator.next();
                emitter.emit(data);
                return generator;
            }
        );
    }
}
```

#### **Financial Use Case Examples**
```java
// Real-world financial operations with Uni/Multi
@RestController
public class FinancialOperationsController {
    
    @GetMapping("/accounts/{id}/balance")
    public Uni<ResponseEntity<BalanceResponse>> getBalance(@PathVariable String id) {
        return accountService.getAccount(id)
            .flatMap(account -> balanceService.getCurrentBalance(account.getId()))
            .map(balance -> ResponseEntity.ok(new BalanceResponse(balance)))
            .onFailure(AccountNotFoundException.class)
            .recoverWithItem(ex -> ResponseEntity.notFound().build());
    }
    
    @GetMapping("/accounts/{id}/transactions")
    public Multi<TransactionDto> getTransactions(@PathVariable String id) {
        return accountService.validateAccountAccess(id)
            .toMulti()
            .flatMap(account -> transactionService.getTransactionHistory(account.getId()))
            .map(TransactionDto::from)
            .onFailure().recoverWithItem(TransactionDto.error("Failed to load transaction"));
    }
}
```

---

### **Lesson 6.2: Mutiny Transformations for Financial Data (90 min)**
*Transforming and manipulating financial data with Mutiny operators*

#### **Basic Transformations**
```java
public class FinancialTransformations {
    
    // Transform account data
    public Uni<AccountSummary> getAccountSummary(String accountId) {
        return accountService.getAccount(accountId)
            .map(account -> new AccountSummary(
                account.getId(),
                account.getOwnerName(),
                account.getAccountType(),
                account.getCreatedDate()
            ));
    }
    
    // Transform with async operations
    public Uni<EnrichedAccount> getEnrichedAccount(String accountId) {
        return accountService.getAccount(accountId)
            .flatMap(account -> 
                balanceService.getCurrentBalance(account.getId())
                    .map(balance -> new EnrichedAccount(account, balance))
            );
    }
    
    // Transform collections of financial data
    public Multi<MonthlyStatement> getMonthlyStatements(String accountId, int months) {
        return Multi.createFrom().range(0, months)
            .map(i -> YearMonth.now().minusMonths(i))
            .onItem().transformToUniAndMerge(month -> 
                statementService.generateStatement(accountId, month)
            );
    }
}
```

#### **Financial Calculations with Transformations**
```java
public class FinancialCalculationService {
    
    // Calculate total portfolio value
    public Uni<Money> calculatePortfolioValue(String userId) {
        return accountService.getUserAccounts(userId)
            .toMulti()
            .flatMap(Multi.createFrom()::iterable)
            .onItem().transformToUniAndMerge(account -> 
                balanceService.getCurrentBalance(account.getId())
            )
            .collect().asList()
            .map(balances -> balances.stream()
                .reduce(Money.zero(Currency.BRL), Money::add)
            );
    }
    
    // Calculate interest for savings accounts
    public Multi<InterestCalculation> calculateMonthlyInterest(List<String> accountIds) {
        return Multi.createFrom().iterable(accountIds)
            .onItem().transformToUniAndMerge(accountId -> 
                Uni.combine().all().unis(
                    accountService.getAccount(accountId),
                    balanceService.getCurrentBalance(accountId),
                    interestRateService.getCurrentRate()
                ).asTuple()
                .map(tuple -> calculateInterest(tuple.getItem1(), tuple.getItem2(), tuple.getItem3()))
            );
    }
    
    private InterestCalculation calculateInterest(Account account, Money balance, BigDecimal rate) {
        Money interest = balance.multiply(rate).divide(BigDecimal.valueOf(12));
        return new InterestCalculation(account.getId(), balance, interest, rate);
    }
}
```

#### **Currency Conversion Pipeline**
```java
public class CurrencyConversionService {
    
    public Uni<Money> convertCurrency(Money amount, Currency targetCurrency) {
        if (amount.getCurrency().equals(targetCurrency)) {
            return Uni.createFrom().item(amount);
        }
        
        return exchangeRateService.getExchangeRate(amount.getCurrency(), targetCurrency)
            .map(rate -> amount.convertTo(targetCurrency, rate))
            .onFailure(ExchangeRateUnavailableException.class)
            .recoverWithUni(ex -> 
                // Fallback to cached rate
                cachedRateService.getLastKnownRate(amount.getCurrency(), targetCurrency)
                    .map(cachedRate -> amount.convertTo(targetCurrency, cachedRate))
            );
    }
    
    // Convert multiple amounts in parallel
    public Multi<ConversionResult> convertMultipleCurrencies(
            List<Money> amounts, Currency targetCurrency) {
        
        return Multi.createFrom().iterable(amounts)
            .onItem().transformToUniAndMerge(amount -> 
                convertCurrency(amount, targetCurrency)
                    .map(converted -> ConversionResult.success(amount, converted))
                    .onFailure().recoverWithItem(ex -> 
                        ConversionResult.failed(amount, ex.getMessage())
                    )
            );
    }
}
```

---

### **Lesson 6.3: Composing Financial Workflows (90 min)**
*Building complex financial operations by combining Uni and Multi*

#### **Sequential Composition**
```java
public class TransferWorkflow {
    
    public Uni<TransferResult> executeTransfer(TransferRequest request) {
        return validateTransferRequest(request)
            .flatMap(validRequest -> getSourceAccount(validRequest.getFromAccountId()))
            .flatMap(sourceAccount -> 
                getDestinationAccount(request.getToAccountId())
                    .map(destAccount -> Tuple2.of(sourceAccount, destAccount))
            )
            .flatMap(accounts -> 
                validateSufficientFunds(accounts.getItem1(), request.getAmount())
                    .map(validation -> accounts)
            )
            .flatMap(accounts -> executeTransferOperation(accounts, request))
            .flatMap(result -> 
                recordTransferAudit(result)
                    .map(audit -> result)
            );
    }
    
    private Uni<TransferRequest> validateTransferRequest(TransferRequest request) {
        return Uni.createFrom().item(() -> {
            if (request.getAmount().compareTo(BigDecimal.ZERO) <= 0) {
                throw new InvalidAmountException("Transfer amount must be positive");
            }
            if (request.getFromAccountId().equals(request.getToAccountId())) {
                throw new InvalidTransferException("Cannot transfer to same account");
            }
            return request;
        });
    }
}
```

#### **Parallel Composition**
```java
public class AccountAnalysisService {
    
    public Uni<AccountAnalysis> performCompleteAnalysis(String accountId) {
        return Uni.combine().all().unis(
            // Parallel operations
            getAccountDetails(accountId),
            calculateAverageBalance(accountId),
            getTransactionCount(accountId),
            assessRiskProfile(accountId),
            checkComplianceStatus(accountId)
        ).asTuple()
        .map(tuple -> new AccountAnalysis(
            tuple.getItem1(), // account details
            tuple.getItem2(), // average balance
            tuple.getItem3(), // transaction count
            tuple.getItem4(), // risk profile
            tuple.getItem5()  // compliance status
        ));
    }
    
    // Parallel processing with different success criteria
    public Uni<RiskAssessment> performRiskAssessment(String accountId) {
        return Uni.combine().any().of(
            // Use first successful result
            internalRiskService.assessRisk(accountId),
            externalRiskService.assessRisk(accountId),
            fallbackRiskService.assessRisk(accountId)
        );
    }
}
```

#### **Complex Financial Pipeline**
```java
public class PIXProcessingPipeline {
    
    public Uni<PIXResult> processPIXPayment(PIXRequest request) {
        return validatePIXRequest(request)
            .flatMap(this::enrichWithAccountData)
            .flatMap(this::performSecurityChecks)
            .flatMap(this::executeInstantTransfer)
            .flatMap(this::notifyParticipants)
            .flatMap(this::reportToBACEN)
            .onFailure().invoke(ex -> logPIXFailure(request, ex))
            .onFailure().recoverWithUni(ex -> handlePIXFailure(request, ex));
    }
    
    private Uni<EnrichedPIXRequest> enrichWithAccountData(PIXRequest request) {
        return Uni.combine().all().unis(
            pixKeyService.resolveKey(request.getDestinationKey()),
            accountService.getAccount(request.getSourceAccountId()),
            limitService.checkPIXLimits(request.getSourceAccountId(), request.getAmount())
        ).asTuple()
        .map(tuple -> new EnrichedPIXRequest(
            request,
            tuple.getItem1(), // resolved destination
            tuple.getItem2(), // source account
            tuple.getItem3()  // limit check
        ));
    }
}
```

---

### **Lesson 6.4: Mutiny Integration with Quarkus (90 min)**
*Leveraging Mutiny's native Quarkus integration for financial applications*

#### **Reactive REST Endpoints**
```java
@Path("/financial")
@ApplicationScoped
public class ReactiveFinancialResource {
    
    @GET
    @Path("/accounts/{id}/balance")
    @Produces(MediaType.APPLICATION_JSON)
    public Uni<BalanceResponse> getBalance(@PathParam("id") String accountId) {
        return accountService.getAccount(accountId)
            .flatMap(account -> balanceService.getCurrentBalance(account.getId()))
            .map(BalanceResponse::new)
            .onFailure(AccountNotFoundException.class)
            .transform(ex -> new WebApplicationException("Account not found", 404));
    }
    
    @POST
    @Path("/transfers")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public Uni<Response> createTransfer(TransferRequest request) {
        return transferService.executeTransfer(request)
            .map(result -> Response.ok(result).build())
            .onFailure().recoverWithItem(ex -> 
                Response.status(400).entity(new ErrorResponse(ex.getMessage())).build()
            );
    }
    
    @GET
    @Path("/accounts/{id}/transactions")
    @Produces(MediaType.SERVER_SENT_EVENTS)
    public Multi<TransactionEvent> streamTransactions(@PathParam("id") String accountId) {
        return transactionService.getTransactionStream(accountId)
            .map(TransactionEvent::from);
    }
}
```

#### **Reactive Database Integration**
```java
@ApplicationScoped
public class ReactiveAccountRepository {
    
    @Inject
    Mutiny.SessionFactory sessionFactory;
    
    public Uni<Account> findById(String id) {
        return sessionFactory.withSession(session ->
            session.find(Account.class, id)
        );
    }
    
    public Uni<Account> save(Account account) {
        return sessionFactory.withTransaction(session ->
            session.merge(account)
        );
    }
    
    public Multi<Account> findByUserId(String userId) {
        return sessionFactory.withSession(session ->
            session.createQuery("FROM Account WHERE userId = :userId", Account.class)
                .setParameter("userId", userId)
                .getResultList()
                .toMulti()
                .flatMap(Multi.createFrom()::iterable)
        );
    }
    
    // Reactive batch operations
    public Uni<Void> updateBalances(List<BalanceUpdate> updates) {
        return sessionFactory.withTransaction(session -> {
            Multi<Void> updateOps = Multi.createFrom().iterable(updates)
                .onItem().transformToUniAndMerge(update ->
                    session.createQuery("UPDATE Account SET balance = :balance WHERE id = :id")
                        .setParameter("balance", update.getNewBalance())
                        .setParameter("id", update.getAccountId())
                        .executeUpdate()
                        .replaceWithVoid()
                );
            
            return updateOps.collect().asList().replaceWithVoid();
        });
    }
}
```

#### **Reactive Messaging for Financial Events**
```java
@ApplicationScoped
public class FinancialEventProcessor {
    
    @Incoming("transaction-events")
    @Outgoing("processed-transactions")
    public Uni<ProcessedTransaction> processTransaction(TransactionEvent event) {
        return Uni.createFrom().item(event)
            .flatMap(this::validateTransaction)
            .flatMap(this::enrichWithAccountData)
            .flatMap(this::applyBusinessRules)
            .map(ProcessedTransaction::new)
            .onFailure().recoverWithItem(ex -> 
                ProcessedTransaction.failed(event, ex.getMessage())
            );
    }
    
    @Incoming("balance-updates")
    public Uni<Void> handleBalanceUpdate(BalanceUpdateEvent event) {
        return accountRepository.updateBalance(event.getAccountId(), event.getNewBalance())
            .flatMap(account -> notificationService.notifyBalanceChange(account))
            .replaceWithVoid();
    }
    
    // PIX event processing
    @Incoming("pix-notifications")
    public Multi<PIXProcessingResult> processPIXNotifications(Multi<PIXNotification> notifications) {
        return notifications
            .onItem().transformToUniAndMerge(notification ->
                pixService.processNotification(notification)
                    .onFailure().recoverWithItem(ex ->
                        PIXProcessingResult.failed(notification, ex.getMessage())
                    )
            );
    }
}
```

---

## 💻 **Hands-on Exercises**

### **Exercise 6.1: Basic Mutiny Operations**
**Duration**: 2 hours | **Difficulty**: ⭐⭐☆☆☆

Implement basic financial operations with Uni and Multi:
- Account balance retrieval
- Transaction history streaming
- Currency conversion
- Error handling patterns

### **Exercise 6.2: Complex Financial Workflows**
**Duration**: 4 hours | **Difficulty**: ⭐⭐⭐⭐☆

Build complex financial workflows:
- Multi-step transfer process
- Parallel risk assessment
- Transaction validation pipeline
- Comprehensive error recovery

### **Exercise 6.3: Reactive Financial API**
**Duration**: 5 hours | **Difficulty**: ⭐⭐⭐⭐⭐

Create a complete reactive financial API:
- Multiple reactive endpoints
- Database integration
- Event streaming
- Performance optimization

---

## 🇧🇷 **Brazilian Financial Mutiny Patterns**

### **PIX with Mutiny**
```java
@ApplicationScoped
public class MutinyPIXService {
    
    public Uni<PIXResult> processInstantPayment(PIXRequest request) {
        return Uni.createFrom().item(request)
            .flatMap(this::validatePIXKey)
            .flatMap(this::checkInstantLimits)
            .flatMap(this::executeInstantTransfer)
            .ifNoItem().after(Duration.ofSeconds(10))
                .failWith(() -> new PIXTimeoutException("PIX timeout"))
            .onFailure().invoke(ex -> bacenReporter.reportFailure(request, ex));
    }
    
    public Multi<PIXNotification> streamPIXNotifications(String accountId) {
        return Multi.createFrom().publisher(
            pixNotificationPublisher.getNotificationsFor(accountId)
        )
        .onItem().transform(this::enrichNotification)
        .onFailure().retry().atMost(3);
    }
}
```

### **Open Banking with Mutiny**
```java
@ApplicationScoped
public class MutinyOpenBankingService {
    
    public Multi<ConsentData> processConsentRequests(Multi<ConsentRequest> requests) {
        return requests
            .onItem().transformToUniAndMerge(request ->
                validateConsent(request)
                    .flatMap(this::processConsent)
                    .onFailure().recoverWithItem(ex ->
                        ConsentData.rejected(request.getId(), ex.getMessage())
                    ),
                10 // Max 10 concurrent consent processing
            );
    }
}
```

---

## 📊 **Assessment**

### **Mutiny Fundamentals Quiz (30 min)**
- Uni vs Multi usage patterns
- Transformation operators
- Composition strategies
- Quarkus integration

### **Implementation Challenge (2.5 hours)**
- Build reactive financial service
- Implement complex workflows
- Handle errors appropriately
- Integrate with Quarkus features

### **Passing Criteria**
- **85%** minimum score on fundamentals quiz
- **Working implementation** with proper Mutiny patterns
- **Effective error handling** and recovery
- **Performance considerations** addressed

---

## 📚 **Additional Resources**

### **Required Reading**
- Mutiny Official Documentation
- Quarkus Reactive Programming Guide
- "Reactive Programming with Mutiny" - Clement Escoffier

### **Brazilian Context**
- PIX Technical Implementation Guide
- BACEN Real-time Processing Requirements
- Open Banking Reactive Patterns

### **Advanced Topics**
- Mutiny performance optimization
- Custom operators development
- Integration with other reactive libraries

---

**Ready to master Mutiny for financial systems?** 🚀

[Continue to Module 07: Financial Operations with Mutiny →](../07-financial-operations/)
