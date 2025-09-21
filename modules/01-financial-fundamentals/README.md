# 💰 Module 01: Financial Domain Fundamentals

> **Master the core patterns that power modern financial systems**

## 🎯 **Learning Objectives**

By the end of this module, you will:
- ✅ Implement precise money handling with BigDecimal
- ✅ Design robust currency exchange systems
- ✅ Model financial transactions with proper audit trails
- ✅ Apply domain-driven design to financial entities
- ✅ Understand Brazilian financial regulations (PIX, BACEN)

---

## 📚 **Module Content**

### **Lesson 1.1: Money Class Design (90 min)**
*The foundation of all financial systems*

#### **Core Concepts**
- **Precision Arithmetic**: Why floating-point fails in finance
- **BigDecimal Mastery**: Scale, rounding modes, arithmetic operations
- **Currency Handling**: ISO 4217 codes, multi-currency support
- **Immutability**: Thread-safe money operations

#### **Hands-on Lab**
```java
// Build a production-ready Money class
public final class Money {
    private final BigDecimal amount;
    private final Currency currency;
    
    public Money add(Money other) {
        validateSameCurrency(other);
        return new Money(
            amount.add(other.amount), 
            currency
        );
    }
}
```

#### **Real-World Application**
- Brazilian Real (BRL) precision handling
- Currency conversion with proper rounding
- Multi-currency wallet implementation

---

### **Lesson 1.2: Transaction Modeling (90 min)**
*Designing bulletproof financial transactions*

#### **Core Concepts**
- **Double-Entry Bookkeeping**: Every transaction has equal debits and credits
- **Transaction States**: Pending → Authorized → Settled → Failed
- **Audit Trails**: Immutable transaction history
- **Reference IDs**: Idempotency and duplicate prevention

#### **Domain Model**
```java
@Entity
public class Transaction {
    @Id private String id;
    @Column(unique = true) private String referenceId;
    private String fromAccountId;
    private String toAccountId;
    private Money amount;
    private TransactionStatus status;
    private Instant createdAt;
    private String description;
}
```

#### **Brazilian Context**
- PIX transaction modeling
- BACEN reporting requirements
- Open Banking transaction formats

---

### **Lesson 1.3: Account Aggregates (90 min)**
*Domain-driven design for financial entities*

#### **Core Concepts**
- **Aggregate Boundaries**: What belongs together
- **Business Invariants**: Rules that must never be violated
- **Event Sourcing**: Capturing all state changes as events
- **Consistency**: Maintaining data integrity across operations

#### **Account Aggregate Design**
```java
@Entity
public class Account {
    @Id private String id;
    private String userId;
    private Money balance;
    @Version private Long version; // Optimistic locking
    
    public void debit(Money amount, String referenceId) {
        validateSufficientFunds(amount);
        validateUniqueReference(referenceId);
        
        this.balance = balance.subtract(amount);
        publishEvent(new AccountDebitedEvent(id, amount, referenceId));
    }
}
```

#### **Business Rules Implementation**
- Overdraft protection
- Daily transaction limits
- Fraud detection triggers
- Compliance checks

---

### **Lesson 1.4: Currency Exchange Systems (60 min)**
*Building robust multi-currency support*

#### **Core Concepts**
- **Exchange Rate Sources**: Central banks, financial data providers
- **Rate Caching**: Performance vs accuracy trade-offs
- **Conversion Precision**: Banker's rounding, scale management
- **Historical Rates**: Point-in-time conversions

#### **Exchange Service Design**
```java
@Service
public class CurrencyExchangeService {
    
    public Money convert(Money source, Currency target, Instant timestamp) {
        ExchangeRate rate = rateProvider.getRate(
            source.getCurrency(), 
            target, 
            timestamp
        );
        
        return source.convertTo(target, rate);
    }
}
```

#### **Brazilian Market Integration**
- BACEN exchange rate APIs
- Real (BRL) conversion patterns
- Cross-border payment handling

---

## 💻 **Hands-on Exercises**

### **Exercise 1.1: Money Class Implementation**
**Duration**: 2 hours | **Difficulty**: ⭐⭐☆☆☆

Build a complete Money class with:
- Precision arithmetic operations
- Currency validation
- Proper equals/hashCode
- Comprehensive test suite

### **Exercise 1.2: Transaction System**
**Duration**: 3 hours | **Difficulty**: ⭐⭐⭐☆☆

Implement a transaction processing system:
- Account debit/credit operations
- Transaction state management
- Audit trail generation
- Idempotency handling

### **Exercise 1.3: Multi-Currency Wallet**
**Duration**: 4 hours | **Difficulty**: ⭐⭐⭐⭐☆

Create a wallet supporting multiple currencies:
- Currency conversion
- Balance aggregation
- Exchange rate management
- Brazilian Real integration

---

## 🇧🇷 **Brazilian Financial Context**

### **PIX Integration Fundamentals**
- **Instant Payments**: 24/7 availability, sub-second settlement
- **PIX Keys**: CPF, email, phone, random key types
- **QR Codes**: Static and dynamic payment codes
- **Regulatory Compliance**: BACEN requirements

### **BACEN Regulations**
- **Resolution 4.658**: Payment institution requirements
- **Circular 3.978**: Operational risk management
- **LGPD Compliance**: Data protection in financial systems
- **Reporting Requirements**: Transaction monitoring and reporting

### **Market Players**
- **Traditional Banks**: Itaú, Bradesco, Banco do Brasil
- **Digital Banks**: Nubank, Inter, C6 Bank
- **Payment Processors**: Stone, PagSeguro, Cielo
- **Fintechs**: PicPay, Mercado Pago, GetNet

---

## 📊 **Assessment**

### **Knowledge Check (30 min)**
- Multiple choice questions on financial fundamentals
- Code review exercises
- Design pattern identification

### **Practical Assessment (90 min)**
- Implement a money transfer system
- Handle currency conversion
- Apply Brazilian financial regulations
- Write comprehensive tests

### **Passing Criteria**
- **80%** minimum score on knowledge check
- **All test cases** passing in practical assessment
- **Code quality** meeting professional standards

---

## 📚 **Additional Resources**

### **Required Reading**
- Martin Fowler: "Analysis Patterns" - Money chapter
- Eric Evans: "Domain-Driven Design" - Aggregate patterns
- BACEN: PIX Regulation Manual (Portuguese)

### **Supplementary Materials**
- ISO 4217 Currency Codes Standard
- Brazilian Financial System Overview
- Double-Entry Bookkeeping Principles

### **Code Examples**
- [Complete Money Class Implementation](examples/money-class/)
- [Transaction Processing System](examples/transaction-system/)
- [PIX Integration Sample](examples/pix-integration/)

---

**Ready to master financial domain fundamentals?** 🚀

[Continue to Module 02: Domain-Driven Design for Finance →](../02-domain-driven-design/)
