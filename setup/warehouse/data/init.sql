CREATE TABLE churn(
   RowNumber       INTEGER  NOT NULL PRIMARY KEY 
  ,CustomerId      INTEGER  NOT NULL
  ,Surname         VARCHAR(23) NOT NULL
  ,CreditScore     INTEGER  NOT NULL
  ,Geography       VARCHAR(7) NOT NULL
  ,Gender          VARCHAR(6) NOT NULL
  ,Age             INTEGER  NOT NULL
  ,Tenure          INTEGER  NOT NULL
  ,Balance         NUMERIC(9,2) NOT NULL
  ,NumOfProducts   INTEGER  NOT NULL
  ,HasCrCard       INTEGER  NOT NULL
  ,IsActiveMember  INTEGER  NOT NULL
  ,EstimatedSalary NUMERIC(9,2) NOT NULL
  ,Exited          INTEGER  NOT NULL
);
