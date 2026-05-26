package dto;

public class KafkaTopic {

    public static final String PAYMENT_EVENTS = "payment-events";
  //  public static final String PAYMENT_SUCCESS = "payment-success";
  //  public static final String PAYMENT_FAILED = "payment-failed";
    
    public static final String DEBIT_EVENTS = "debit-topic";
  //  public static final String DEBIT_FAILED = "debit-failed";
  //  public static final String DEBIT_SUCCESS = "debit-success";
    
    
    public static final String CREDIT_EVENTS = "credit-topic";
   // public static final String CREDIT_FAILED = "credit-failed";
  //  public static final String CREDIT_SUCCESS = "credit-success";
    
    public static final String REFUND_EVENT = "refund-topic";

    public static final String PAYMENT_DLT = "payment-events-dlt";
    public static final String DEBIT_DLT = "debit-events-dlt";
    public static final String CREDIT_DLT = "credit-events-dlt";
}