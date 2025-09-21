# 🏗️ Module 02: Domain-Driven Design for Finance

> **Architect robust financial systems using domain-driven design principles**

## 🎯 **Learning Objectives**

By the end of this module, you will:
- ✅ Design financial aggregates with proper boundaries
- ✅ Implement event sourcing for audit and compliance
- ✅ Model complex business rules and invariants
- ✅ Apply CQRS patterns to financial operations
- ✅ Build domain services for financial calculations

---

## 📚 **Module Content**

### **Lesson 2.1: Financial Domain Modeling (90 min)**
*Capturing the essence of financial business logic*

#### **Core Concepts**
- **Ubiquitous Language**: Speaking the business language in code
- **Bounded Contexts**: Separating different financial domains
- **Domain Entities**: Identity and lifecycle management
- **Value Objects**: Immutable financial concepts

#### **Financial Domain Map**
```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Account       │    │   Payment       │    │   Compliance    │
│   Management    │    │   Processing    │    │   & Reporting   │
│                 │    │                 │    │                 │
│ • Accounts      │    │ • Transactions  │    │ • Audit Logs    │
│ • Balances      │    │ • Transfers     │    │ • Regulations   │
│ • Limits        │    │ • Settlements   │    │ • Risk Rules    │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

#### **Entity vs Value Object Design**
```java
// Entity - has identity and lifecycle
@Entity
public class Account {
    @Id private AccountId id;
    private UserId userId;
    private Money balance;
    private AccountStatus status;
}

// Value Object - immutable, no identity
public record Money(BigDecimal amount, Currency currency) {
    public Money add(Money other) {
        validateSameCurrency(other);
        return new Money(amount.add(other.amount), currency);
    }
}
```

---

### **Lesson 2.2: Aggregate Design Patterns (90 min)**
*Building consistent and scalable financial aggregates*

#### **Core Concepts**
- **Aggregate Roots**: Single entry point for business operations
- **Consistency Boundaries**: What must be consistent together
- **Invariant Protection**: Enforcing business rules
- **Aggregate Sizing**: Performance vs consistency trade-offs

#### **Account Aggregate Implementation**
```java
@Entity
public class Account {
    @Id private AccountId id;
    private UserId userId;
    private Money balance;
    private List<TransactionLimit> limits;
    @Version private Long version;
    
    // Business operations
    public TransactionResult transfer(Money amount, AccountId targetId, String referenceId) {
        // 1. Validate business rules
        validateTransactionLimits(amount);
        validateSufficientFunds(amount);
        validateUniqueReference(referenceId);
        
        // 2. Apply state changes
        this.balance = balance.subtract(amount);
        
        // 3. Publish domain events
        publishEvent(new MoneyTransferInitiated(id, targetId, amount, referenceId));
        
        return TransactionResult.success(generateTransactionId());
    }
    
    private void validateTransactionLimits(Money amount) {
        limits.forEach(limit -> limit.validate(amount));
    }
}
```

#### **Brazilian Banking Aggregates**
- **PIX Account**: Instant payment capabilities
- **Savings Account**: Interest calculation rules
- **Credit Account**: Credit limit and billing cycles
- **Investment Account**: Portfolio and risk management

---

### **Lesson 2.3: Event Sourcing for Financial Systems (90 min)**
*Capturing every financial state change as immutable events*

#### **Core Concepts**
- **Event Store**: Immutable sequence of domain events
- **Event Replay**: Rebuilding state from events
- **Snapshots**: Performance optimization for large event streams
- **Temporal Queries**: Point-in-time state reconstruction

#### **Financial Event Design**
```java
// Base event interface
public interface DomainEvent {
    String getEventId();
    Instant getTimestamp();
    String getAggregateId();
    Long getVersion();
}

// Specific financial events
public record AccountCreated(
    String eventId,
    Instant timestamp,
    String accountId,
    String userId,
    Money initialBalance,
    Long version
) implements DomainEvent {}

public record MoneyDeposited(
    String eventId,
    Instant timestamp,
    String accountId,
    Money amount,
    String referenceId,
    Long version
) implements DomainEvent {}
```

#### **Event Store Implementation**
```java
@Repository
public class EventStore {
    
    public void saveEvents(String aggregateId, List<DomainEvent> events, Long expectedVersion) {
        // Optimistic concurrency control
        validateExpectedVersion(aggregateId, expectedVersion);
        
        // Store events atomically
        events.forEach(event -> {
            eventRepository.save(EventData.from(event));
        });
    }
    
    public List<DomainEvent> getEvents(String aggregateId, Long fromVersion) {
        return eventRepository
            .findByAggregateIdAndVersionGreaterThan(aggregateId, fromVersion)
            .stream()
            .map(EventData::toDomainEvent)
            .toList();
    }
}
```

#### **Compliance Benefits**
- **Immutable Audit Trail**: Every change is permanently recorded
- **Regulatory Reporting**: Easy to generate compliance reports
- **Forensic Analysis**: Investigate suspicious activities
- **Time Travel**: See account state at any point in history

---

### **Lesson 2.4: CQRS for Financial Operations (90 min)**
*Separating read and write models for optimal performance*

#### **Core Concepts**
- **Command Side**: Handles business operations and state changes
- **Query Side**: Optimized read models for different use cases
- **Eventual Consistency**: Accepting temporary inconsistency for performance
- **Projection Building**: Creating specialized views from events

#### **CQRS Architecture**
```
Commands (Write Side)          Events           Queries (Read Side)
┌─────────────────┐           ┌─────┐          ┌─────────────────┐
│ Transfer Money  │──────────▶│Event│─────────▶│ Account Balance │
│ Create Account  │           │Store│          │ Transaction     │
│ Set Limits      │           │     │          │ History         │
└─────────────────┘           └─────┘          │ Compliance      │
                                               │ Reports         │
                                               └─────────────────┘
```

#### **Command Handler Implementation**
```java
@Component
public class TransferMoneyHandler {
    
    @Transactional
    public TransactionResult handle(TransferMoneyCommand command) {
        // Load aggregate from event store
        Account account = accountRepository.findById(command.fromAccountId());
        
        // Execute business operation
        TransactionResult result = account.transfer(
            command.amount(),
            command.toAccountId(),
            command.referenceId()
        );
        
        // Save new events
        accountRepository.save(account);
        
        return result;
    }
}
```

#### **Read Model Projections**
```java
// Optimized for balance queries
@Entity
public class AccountBalanceView {
    @Id private String accountId;
    private BigDecimal availableBalance;
    private BigDecimal pendingBalance;
    private Instant lastUpdated;
}

// Optimized for transaction history
@Entity
public class TransactionHistoryView {
    @Id private String transactionId;
    private String accountId;
    private BigDecimal amount;
    private String description;
    private Instant timestamp;
    private TransactionType type;
}
```

---

## 💻 **Hands-on Exercises**

### **Exercise 2.1: Account Aggregate Design**
**Duration**: 3 hours | **Difficulty**: ⭐⭐⭐☆☆

Design and implement a complete Account aggregate:
- Business rule validation
- Event publishing
- Optimistic locking
- Unit test coverage

### **Exercise 2.2: Event Sourcing Implementation**
**Duration**: 4 hours | **Difficulty**: ⭐⭐⭐⭐☆

Build an event sourcing system:
- Event store with persistence
- Aggregate reconstruction from events
- Snapshot mechanism
- Event replay functionality

### **Exercise 2.3: CQRS Financial System**
**Duration**: 5 hours | **Difficulty**: ⭐⭐⭐⭐⭐

Implement CQRS pattern:
- Command handlers for financial operations
- Event-driven read model updates
- Multiple specialized projections
- Performance optimization

---

## 🇧🇷 **Brazilian Financial Domain**

### **PIX Domain Model**
```java
public class PIXAccount {
    private List<PIXKey> keys;
    private PIXLimits limits;
    
    public PIXTransactionResult sendPIX(Money amount, PIXKey destinationKey) {
        validatePIXLimits(amount);
        validateKeyOwnership(destinationKey);
        
        // PIX is always instant and irrevocable
        return processInstantTransfer(amount, destinationKey);
    }
}

public record PIXKey(PIXKeyType type, String value) {
    // CPF, Email, Phone, Random
}
```

### **Open Banking Integration**
- **Account Information**: Balance and transaction sharing
- **Payment Initiation**: Third-party payment requests
- **Consent Management**: User authorization flows
- **Data Security**: Encryption and tokenization

### **BACEN Compliance Events**
```java
public record RegulatoryReportEvent(
    String eventId,
    Instant timestamp,
    String reportType,
    Map<String, Object> reportData,
    String regulatoryPeriod
) implements DomainEvent {}
```

---

## 📊 **Assessment**

### **Design Review (45 min)**
- Aggregate boundary analysis
- Event design evaluation
- CQRS architecture review

### **Implementation Challenge (2 hours)**
- Build a complete financial aggregate
- Implement event sourcing
- Create read model projections
- Handle Brazilian regulatory requirements

### **Passing Criteria**
- **85%** minimum score on design review
- **Working implementation** with all requirements
- **Proper separation** of concerns and patterns

---

## 📚 **Additional Resources**

### **Required Reading**
- Eric Evans: "Domain-Driven Design" - Aggregates and Services
- Vernon Vaughn: "Implementing Domain-Driven Design"
- Greg Young: "CQRS Documents" collection

### **Brazilian Context**
- BACEN: Open Banking Technical Standards
- PIX: Technical Specifications and Use Cases
- LGPD: Data Protection in Financial Systems

### **Advanced Topics**
- Event Sourcing Patterns and Anti-patterns
- CQRS Performance Optimization
- Microservices and Bounded Contexts

---

**Ready to architect world-class financial systems?** 🚀

[Continue to Module 03: Concurrency in Financial Systems →](../03-concurrency-control/)
