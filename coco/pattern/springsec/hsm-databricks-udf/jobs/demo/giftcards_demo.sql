-- The DEID demo table: 20 gift-card rows, enough to see every method work
-- (hsm-databricks-udf/jobs/demo/README.md). Replace <catalog>.
--
-- Every value is made up and can't belong to a real person: SSNs start 000 or 666
-- (never issued), emails are @example.com, phones are 555-01xx, and the card numbers
-- start 9999 and fail the card checksum.
--
-- Rows to look at in the output:
--   1, 2, 3    one member with three cards; row 3 writes the same member ID, SSN, email
--              and phone in another format (spaces, no dashes, upper case)
--   4, 5       a repeat member, aged 90, in a restricted ZIP3 (036)
--   7          an SSN with leading zeros, age 95, a restricted ZIP3 (059)
--   8, 9       same name, different people
--   18         aged 89, but born in 1936: birth-year is capped by year
--   20         empty fields

CREATE SCHEMA IF NOT EXISTS <catalog>.deid_test;
CREATE VOLUME IF NOT EXISTS <catalog>.deid_test.libs;      -- the wheel
CREATE VOLUME IF NOT EXISTS <catalog>.deid_test.deid;      -- profiles/
CREATE VOLUME IF NOT EXISTS <catalog>.deid_test.deid_out;  -- one folder per profile

CREATE OR REPLACE TABLE <catalog>.deid_test.giftcards_demo (
  id INT, member_id STRING, first_name STRING, last_name STRING, ssn STRING, dob DATE, age INT,
  email STRING, phone STRING, zip STRING, card_number STRING, card_pin STRING, card_type STRING,
  amount DECIMAL(10,2), status STRING, issued_date TIMESTAMP);

INSERT INTO <catalog>.deid_test.giftcards_demo VALUES
  (1 , 'M1234567'  , 'Jane' , 'Doe'    , '000-12-3456', DATE'1985-03-14', 41  , 'jane.doe@example.com'    , '312-555-0142'  , '60614-2231', '9999-0000-0000-0017', '4821', 'REWARD', 25.00 , 'ACTIVE'  , TIMESTAMP'2026-11-02 10:15:00'),
  (2 , 'M1234567'  , 'Jane' , 'Doe'    , '000-12-3456', DATE'1985-03-14', 41  , 'jane.doe@example.com'    , '312-555-0142'  , '60614-2231', '9999-0000-0000-0025', '1122', 'REWARD', 10.00 , 'REDEEMED', TIMESTAMP'2026-11-05 12:00:00'),
  (3 , ' M1234567 ', 'Jane' , 'Doe'    , '000123456'  , DATE'1985-03-14', 41  , 'Jane.Doe@Example.com'    , '(312) 555-0142', '60614'     , '9999000000000033'   , '9034', 'GIFT'  , -5.00 , 'ADJUSTED', TIMESTAMP'2026-11-09 09:30:00'),
  (4 , 'M7654321'  , 'Raj'  , 'Patel'  , '000-45-0078', DATE'1936-07-01', 90  , 'raj.patel@example.com'   , '603-555-0118'  , '03601'     , '9999-0000-0000-0041', '7750', 'REWARD', 100.00, 'REDEEMED', TIMESTAMP'2026-10-18 08:00:00'),
  (5 , 'M7654321'  , 'Raj'  , 'Patel'  , '000-45-0078', DATE'1936-07-01', 90  , 'raj.patel@example.com'   , '603-555-0118'  , '03601'     , '9999-0000-0000-0058', '3316', 'GIFT'  , 50.00 , 'ACTIVE'  , TIMESTAMP'2026-12-01 14:20:00'),
  (6 , 'M0012345'  , 'Maria', 'Lopez'  , '666-07-1234', DATE'1990-11-30', 36  , 'maria.lopez@example.com' , '213-555-0163'  , '90012'     , '9999-0000-0000-0066', '6402', 'REWARD', 15.00 , 'ACTIVE'  , TIMESTAMP'2026-09-14 16:45:00'),
  (7 , 'M0000042'  , 'Ann'  , 'Li'     , '000-00-0042', DATE'1931-01-15', 95  , 'al@example.com'          , '802-555-0107'  , '05901'     , '9999-0000-0000-0074', '0007', 'REWARD', 75.00 , 'ACTIVE'  , TIMESTAMP'2025-12-29 11:05:00'),
  (8 , 'M3300187'  , 'Tom'  , 'Becker' , '666-31-9080', DATE'1972-06-08', 54  , 'tom.becker@example.com'  , '404-555-0151'  , '30303-1100', '9999-0000-0000-0082', '5521', 'GIFT'  , 20.00 , 'EXPIRED' , TIMESTAMP'2025-08-03 07:50:00'),
  (9 , 'M3300188'  , 'Tom'  , 'Becker' , '666-31-9081', DATE'1999-02-17', 27  , 't.becker@example.com'    , '404-555-0152'  , '30303'     , '9999-0000-0000-0090', '8143', 'GIFT'  , 20.00 , 'ACTIVE'  , TIMESTAMP'2026-08-03 07:55:00'),
  (10, 'M4410902'  , 'Aisha', 'Khan'   , '000-88-4100', DATE'2001-09-23', 25  , 'aisha.khan@example.com'  , '713-555-0129'  , '77002'     , '9999-0000-0000-0108', '2290', 'REWARD', 35.50 , 'ACTIVE'  , TIMESTAMP'2026-07-21 13:10:00'),
  (11, 'M4410902'  , 'Aisha', 'Khan'   , '000-88-4100', DATE'2001-09-23', 25  , 'aisha.khan@example.com'  , '713-555-0129'  , '77002'     , '9999-0000-0000-0116', '4478', 'REWARD', 12.25 , 'REDEEMED', TIMESTAMP'2026-07-28 18:00:00'),
  (12, 'M5550001'  , 'Wei'  , 'Chen'   , '666-54-0001', DATE'1968-12-31', 57  , 'wei.chen@example.com'    , '206-555-0174'  , '98101'     , '9999-0000-0000-0124', '1005', 'REWARD', 60.00 , 'ACTIVE'  , TIMESTAMP'2026-06-30 23:59:00'),
  (13, 'M5550002'  , 'Olga' , 'Ivanova', '000-61-7702', DATE'1947-04-04', 79  , 'olga.ivanova@example.com', '307-555-0135'  , '82101'     , '9999-0000-0000-0132', '3907', 'GIFT'  , 40.00 , 'ACTIVE'  , TIMESTAMP'2026-05-12 10:00:00'),
  (14, 'M6021177'  , 'José' , 'García' , '666-20-3344', DATE'1983-10-10', 43  , 'jose.garcia@example.com' , '505-555-0188'  , '87501'     , '9999-0000-0000-0140', '6618', 'REWARD', 22.00 , 'VOID'    , TIMESTAMP'2026-04-01 12:30:00'),
  (15, 'M6021178'  , 'Grace', 'Okafor' , '000-73-9150', DATE'1995-05-26', 31  , 'grace.okafor@example.com', '617-555-0196'  , '02108-0003', '9999-0000-0000-0157', '7284', 'REWARD', 18.75 , 'ACTIVE'  , TIMESTAMP'2026-03-17 15:15:00'),
  (16, 'M7100020'  , 'Liam' , 'Murphy' , '666-99-0101', DATE'2004-08-19', 22  , 'liam.murphy@example.com' , '215-555-0111'  , '19103'     , '9999-0000-0000-0165', '5093', 'GIFT'  , 30.00 , 'ACTIVE'  , TIMESTAMP'2026-02-14 09:00:00'),
  (17, 'M7100021'  , 'Sara' , 'Haddad' , '000-05-6006', DATE'1979-01-02', 47  , 'sara.haddad@example.com' , '602-555-0144'  , '85004'     , '9999-0000-0000-0173', '8860', 'REWARD', 45.00 , 'REDEEMED', TIMESTAMP'2026-01-05 17:40:00'),
  (18, 'M8099990'  , 'Noah' , 'Kim'    , '666-12-0909', DATE'1936-12-30', 89  , 'noah.kim@example.com'    , '808-555-0120'  , '96813'     , '9999-0000-0000-0181', '1471', 'REWARD', 80.00 , 'ACTIVE'  , TIMESTAMP'2025-11-11 11:11:00'),
  (19, 'M9000003'  , 'Emma' , 'Schmidt', '000-39-2718', DATE'1958-03-12', 68  , 'emma.schmidt@example.com', '614-555-0139'  , '43215'     , '9999-0000-0000-0199', '9352', 'GIFT'  , 5.00  , 'ACTIVE'  , TIMESTAMP'2025-10-02 08:25:00'),
  (20, 'M9999999'  , NULL   , NULL     , NULL         , NULL            , NULL, NULL                      , NULL            , NULL        , NULL                 , NULL  , 'REWARD', 10.00 , 'ACTIVE'  , NULL);
