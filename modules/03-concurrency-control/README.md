# 🔒 Module 03: Concurrency in Financial Systems

> **Master concurrent operations and data consistency in high-volume financial applications**

## 🎯 **Learning Objectives**

By the end of this module, you will:
- ✅ Implement optimistic locking for financial operations
- ✅ Prevent race conditions in concurrent transactions
- ✅ Design thread-safe financial calculations
- ✅ Handle database isolation levels appropriately
- ✅ Build resilient concurrent systems for Brazilian financial markets

---

## 📚 **Module Content**

### **Lesson 3.1: Optimistic Locking in Financial Systems (90 min)**
*Preventing lost updates without blocking operations*

#### **Core Concepts**
- **Optimistic vs Pessimistic Locking**: When to use each approach
- **Version-Based Locking**: Using @Version for conflict detection
- **Timestamp-Based Locking**: Alternative versioning strategies
- **Conflict Resolution**: Handling concurrent modification exceptions

#### **The Lost Update Problem**
```java
// DANGEROUS: Without proper locking
public void transfer(String accountId, BigDecimal amount) {
    Account account = repository.findById(accountId);
    BigDecimal newBalance = account.getBalance().subtract(amount);
    account.setBalance(newBalance);
    repository.save(account);
    // Race condition: balance could be overwritten!
}
```

#### **Optimistic Locking Solution**
```java
@Entity
public class Account {
    @Id private String id;
    private BigDecimal balance;
    @Version private Long version; // JPA optimistic locking
    
    public void debit(Money amount) {
        validateSufficientFunds(amount);
        this.balance = this.balance.subtract(amount.getAmount());
        // Version automatically incremented on save
        // OptimisticLockException thrown if version mismatch
    }
}

@Service
@Transactional
public class AccountService {
    
    @Retryable(value = OptimisticLockingFailureException.class, maxAttempts = 3)
    public void transferMoney(String fromId, String toId, Money amount) {
        Account fromAccount = accountRepository.findById(fromId);
        Account toAccount = accountRepository.findById(toId);
        
        fromAccount.debit(amount);
        toAccount.credit(amount);
        
        // Both saves must succeed or transaction rolls back
        accountRepository.save(fromAccount);
        accountRepository.save(toAccount);
    }
}
```

#### **Brazilian Banking Scenarios**
- **PIX Transfers**: High-frequency concurrent operations
- **Investment Trades**: Multiple users trading same assets
- **Credit Card Processing**: Simultaneous authorization requests
- **Account Balance Updates**: Real-time balance modifications

---

### **Lesson 3.2: Race Condition Prevention (90 min)**
*Identifying and eliminating dangerous race conditions*

#### **Core Concepts**
- **Critical Sections**: Code that must execute atomically
- **Atomic Operations**: Indivisible database operations
- **Compare-and-Swap**: Lock-free programming techniques
- **Idempotency**: Making operations safely repeatable

#### **Common Race Conditions in Finance**
```java
// RACE CONDITION: Check-then-act pattern
public boolean withdrawMoney(String accountId, BigDecimal amount) {
    Account account = getAccount(accountId);
    
    // Time gap here - balance could change!
    if (account.getBalance().compareTo(amount) >= 0) {
        account.setBalance(account.getBalance().subtract(amount));
        return true;
    }
    return false;
}

// SOLUTION: Atomic operation with business rule validation
@Entity
public class Account {
    public WithdrawalResult withdraw(Money amount) {
        if (balance.compareTo(amount) < 0) {
            return WithdrawalResult.insufficientFunds();
        }
        
        // Atomic update with constraint check
        this.balance = this.balance.subtract(amount.getAmount());
        return WithdrawalResult.success();
    }
}
```

#### **Database-Level Atomic Operations**
```sql
-- Atomic balance update with constraint
UPDATE accounts 
SET balance = balance - ?, version = version + 1
WHERE id = ? 
  AND balance >= ?  -- Ensure sufficient funds
  AND version = ?;  -- Optimistic locking

-- Check affected rows to confirm success
```

#### **Thread-Safe Financial Calculations**
```java
@Component
public class InterestCalculator {
    private final AtomicReference<BigDecimal> dailyRate = new AtomicReference<>();
    
    public Money calculateInterest(Money principal, int days) {
        BigDecimal rate = dailyRate.get();
        BigDecimal interest = principal.getAmount()
            .multiply(rate)
            .multiply(BigDecimal.valueOf(days))
            .setScale(2, RoundingMode.HALF_UP);
            
        return new Money(interest, principal.getCurrency());
    }
    
    // Thread-safe rate updates
    public void updateDailyRate(BigDecimal newRate) {
        dailyRate.set(newRate);
    }
}
```

---

### **Lesson 3.3: Database Isolation Levels (90 min)**
*Choosing the right consistency guarantees for financial operations*

#### **Core Concepts**
- **ACID Properties**: Atomicity, Consistency, Isolation, Durability
- **Isolation Levels**: Read Uncommitted, Read Committed, Repeatable Read, Serializable
- **Phantom Reads**: New rows appearing during transaction
- **Performance vs Consistency**: Trade-offs in high-volume systems

#### **Isolation Level Comparison**
```java
// READ_COMMITTED (Default) - Good for most financial operations
@Transactional(isolation = Isolation.READ_COMMITTED)
public void processPayment(PaymentRequest request) {
    // Sees committed data only
    // Allows non-repeatable reads
    // Good balance of consistency and performance
}

// REPEATABLE_READ - For financial reports requiring consistency
@Transactional(isolation = Isolation.REPEATABLE_READ)
public FinancialReport generateMonthlyReport(String accountId, YearMonth month) {
    // Same data read multiple times returns same results
    // Prevents non-repeatable reads
    // May encounter phantom reads
}

// SERIALIZABLE - For critical financial operations
@Transactional(isolation = Isolation.SERIALIZABLE)
public void processHighValueTransfer(TransferRequest request) {
    // Highest consistency guarantee
    // Prevents all anomalies
    // Significant performance impact
}
```

#### **Brazilian Financial Regulations**
```java
// BACEN requires certain operations to be serializable
@Transactional(isolation = Isolation.SERIALIZABLE)
public void processRegulatoryReport(String period) {
    // Must ensure complete consistency for regulatory compliance
    List<Transaction> transactions = getTransactionsForPeriod(period);
    RegulatoryReport report = generateReport(transactions);
    submitToBACEN(report);
}
```

#### **Performance Optimization Strategies**
- **Read Replicas**: Route read-only queries to replicas
- **Batch Processing**: Group operations to reduce lock contention
- **Partitioning**: Distribute data to reduce conflicts
- **Connection Pooling**: Optimize database connection usage

---

### **Lesson 3.4: Distributed Locking and Coordination (90 min)**
*Managing concurrency across multiple services and databases*

#### **Core Concepts**
- **Distributed Locks**: Coordination across multiple nodes
- **Leader Election**: Ensuring single active processor
- **Saga Patterns**: Managing distributed transactions
- **Eventual Consistency**: Accepting temporary inconsistencies

#### **Redis Distributed Locking**
```java
@Component
public class DistributedLockService {
    private final RedisTemplate<String, String> redisTemplate;
    
    public boolean acquireLock(String lockKey, String lockValue, Duration timeout) {
        String result = redisTemplate.execute((RedisCallback<String>) connection -> {
            return connection.set(
                lockKey.getBytes(),
                lockValue.getBytes(),
                Expiration.from(timeout),
                RedisStringCommands.SetOption.SET_IF_ABSENT
            );
        });
        
        return "OK".equals(result);
    }
    
    public void releaseLock(String lockKey, String lockValue) {
        String script = """
            if redis.call('get', KEYS[1]) == ARGV[1] then
                return redis.call('del', KEYS[1])
            else
                return 0
            end
            """;
            
        redisTemplate.execute(new DefaultRedisScript<>(script, Long.class),
            Collections.singletonList(lockKey), lockValue);
    }
}
```

#### **Financial Use Cases for Distributed Locking**
```java
@Service
public class PIXProcessingService {
    
    public void processInstantPayment(PIXPaymentRequest request) {
        String lockKey = "pix:processing:" + request.getTransactionId();
        String lockValue = UUID.randomUUID().toString();
        
        if (lockService.acquireLock(lockKey, lockValue, Duration.ofMinutes(5))) {
            try {
                // Process PIX payment atomically
                validatePayment(request);
                debitSourceAccount(request);
                creditDestinationAccount(request);
                notifyParticipants(request);
            } finally {
                lockService.releaseLock(lockKey, lockValue);
            }
        } else {
            throw new PaymentProcessingException("Payment already being processed");
        }
    }
}
```

---

## 💻 **Hands-on Exercises**

### **Exercise 3.1: Optimistic Locking Implementation**
**Duration**: 3 hours | **Difficulty**: ⭐⭐⭐☆☆

Implement optimistic locking for account operations:
- Add @Version field to Account entity
- Handle OptimisticLockException with retries
- Test concurrent modification scenarios
- Measure performance impact

### **Exercise 3.2: Race Condition Detection and Fix**
**Duration**: 4 hours | **Difficulty**: ⭐⭐⭐⭐☆

Identify and fix race conditions:
- Create multi-threaded test scenarios
- Implement atomic operations
- Use database constraints for validation
- Verify thread safety with stress tests

### **Exercise 3.3: Distributed Transaction System**
**Duration**: 5 hours | **Difficulty**: ⭐⭐⭐⭐⭐

Build a distributed locking system:
- Implement Redis-based distributed locks
- Handle lock timeouts and failures
- Create saga pattern for multi-service transactions
- Test failure scenarios and recovery

---

## 🇧🇷 **Brazilian Financial Concurrency Challenges**

### **PIX High-Volume Processing**
```java
// PIX processes millions of transactions per day
@Service
public class PIXConcurrencyHandler {
    
    // Partition processing by PIX key hash
    public void processPayment(PIXPayment payment) {
        String partition = getPartition(payment.getDestinationKey());
        
        // Use partition-specific locks to reduce contention
        String lockKey = "pix:partition:" + partition;
        processWithLock(lockKey, () -> executePayment(payment));
    }
    
    private String getPartition(String pixKey) {
        return String.valueOf(Math.abs(pixKey.hashCode()) % 100);
    }
}
```

### **Open Banking Concurrent Access**
```java
// Multiple TPPs accessing same account data
@Service
public class OpenBankingConcurrencyManager {
    
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public AccountData getAccountData(String accountId, String tppId) {
        // Ensure consistent view while allowing concurrent reads
        validateTPPPermissions(tppId, accountId);
        return accountRepository.findByIdWithLock(accountId);
    }
}
```

### **BACEN Reporting Consistency**
```java
// Regulatory reports must be consistent and complete
@Transactional(isolation = Isolation.SERIALIZABLE)
public void generateRegulatoryReport(ReportPeriod period) {
    // Lock entire dataset for consistent reporting
    List<Transaction> transactions = transactionRepository
        .findByPeriodWithLock(period);
    
    RegulatoryReport report = buildCompliantReport(transactions);
    submitToBACEN(report);
}
```

---

## 📊 **Assessment**

### **Concurrency Analysis (45 min)**
- Identify race conditions in code samples
- Choose appropriate isolation levels
- Design locking strategies

### **Implementation Challenge (2.5 hours)**
- Build concurrent financial system
- Handle optimistic locking conflicts
- Implement distributed coordination
- Test under high concurrency

### **Passing Criteria**
- **85%** minimum score on analysis
- **Thread-safe implementation** with proper locking
- **Performance benchmarks** meeting requirements
- **Proper error handling** for concurrency conflicts

---

## 📚 **Additional Resources**

### **Required Reading**
- Brian Goetz: "Java Concurrency in Practice"
- Martin Kleppmann: "Designing Data-Intensive Applications" - Transactions chapter
- Database vendor documentation on isolation levels

### **Brazilian Context**
- PIX Technical Specifications: Concurrency Requirements
- BACEN Circular 3.978: Operational Risk Management
- Open Banking Technical Standards: Concurrent Access Patterns

### **Advanced Topics**
- Lock-free programming techniques
- MVCC (Multi-Version Concurrency Control)
- Distributed consensus algorithms (Raft, PBFT)

---

**Ready to master concurrent financial systems?** 🚀

[Continue to Module 04: API Reliability Patterns →](../04-api-reliability/)
