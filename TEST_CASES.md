# Traceability & Test Cases (`US-001` – `US-036`)

All unit and SIT tests run cleanly in the VM with `go test -v ./...` using in-memory store/broker adapters and the Temporal Go SDK `testsuite.WorkflowTestSuite`. Live Docker Compose validation (real Postgres, RabbitMQ AMQP, and Temporal server) runs on the user's MacBook Pro via `make up`.

| Story ID | BRD Req | Area | Test Function / Implementation | Expected Result | Verified in VM |
|---|---|---|---|---|---|
| US-001 | BR-001 | FedNow gateway connectivity & failover | `TestSIT_HealthEchoAndCertRotation` | Echo succeeds; failover/circuit breaker flag exposed | Yes (simulated GW) |
| US-002 | BR-001 | TCH RTP gateway & circuit breaker | `TestSIT_HealthEchoAndCertRotation` | RTP health toggles false cleanly on outage | Yes (simulated GW) |
| US-003 | BR-002 | `admi.004` echo/ping & health alerts | `TestSIT_HealthEchoAndCertRotation`, `TestSIT_TemporalWorkflows` | `admi.004` events returned & workflow alerts on failure | Yes |
| US-004 | BR-002 | TLS/mTLS & XMLDSig cert expiry rotation | `TestSIT_HealthEchoAndCertRotation`, `TestSIT_TemporalWorkflows` | Flags cert expiring within 60 days (`cert-fednow-mtls-1`) | Yes |
| US-005 | BR-003 | FedNow ISO 20022 XML parser/validator | `TestMarshalAndParsePacs008XML_FedNowAndRTP`, `TestValidateCanonicalPayment_RejectsInvalidInputs` | Valid XML roundtrips; invalid currency/amount/RTN/charset returns `FF01`/`AM02`/`AGNT` | Yes |
| US-006 | BR-003 | TCH RTP ISO 20022 XML canonical mapper | `TestMarshalAndParsePacs008XML_FedNowAndRTP` | Maps `tch.rtp.01` into unified canonical model | Yes |
| US-007 | BR-004 | Idempotency (`Idempotency-Key`/`MsgId`/`EndToEndId`/`UETR`) | `TestSIT_OutboundHappyPath_SmartRoutingAndIdempotency`, `TestSIT_InboundPacs008XMLAndExceptions`, `TestSIT_BrokerDedupRetryAndDLQ` | Duplicate returns original status with zero double-posting | Yes |
| US-008 | BR-005 | Inbound real-time account validation | `TestSIT_InboundPacs008XMLAndExceptions` | Closed→`AC04`, Restricted→`AC06`, Missing→`AC01` | Yes |
| US-009 | BR-006 | Real-time OFAC/SDN screening | `TestSIT_ScreeningAndLimitsExceptions/OFAC_Sanctions_Hit` | `BLOCK_HIT` with `RR04`, audit logged | Yes |
| US-010 | BR-006 | Real-time fraud scoring | `TestSIT_ScreeningAndLimitsExceptions/Fraud_Block` | `BLOCK_HIT` with `FRAD` (score 95) | Yes |
| US-011 | BR-007 | Inbound immediate credit posting | `TestSIT_InboundPacs008XMLAndExceptions` | Balance updated immediately (`5000.00 -> 5750.00`) | Yes |
| US-012 | BR-007 | `pacs.002` ACCEPT/RJCT SLA response | `TestSIT_InboundPacs008XMLAndExceptions` | Returns `ACSC` or `RJCT` linking original `UETR` | Yes |
| US-013 | BR-008 | Outbound `pain.001` initiation API | `TestSIT_OutboundHappyPath_SmartRoutingAndIdempotency` | Unified endpoint returns `SETTLED` & `UETR` | Yes |
| US-014 | BR-008 | Smart dual-rail routing engine | `TestSIT_OutboundHappyPath_SmartRoutingAndIdempotency` | Picks lower-cost eligible rail (`RTP` at `$0.035` vs `FedNow` `$0.045`) | Yes |
| US-015 | BR-009 | Outbound memo-hold → hard-post / release on RJCT | `TestSIT_OutboundHappyPath_SmartRoutingAndIdempotency`, `TestSIT_OutboundExceptions_RJCTCompensationAndTimeoutPacs028` | Hold hard-posted on `ACSC`; reversed atomically on `RJCT` | Yes |
| US-016 | BR-010 | Timeout → `pacs.028` recovery (no blind retry) | `TestSIT_OutboundExceptions_RJCTCompensationAndTimeoutPacs028`, `TestSIT_TemporalWorkflows` | `HTTP 504` transitions to `pacs.028` inquiry, resolves `SETTLED` | Yes |
| US-017 | BR-011 | Outbound RfP (`pain.013`) & cancel (`camt.055`) | `TestSIT_RfPLifecycle` | Creates `PENDING` RfP; cancels to `CANCELLED` | Yes |
| US-018 | BR-012 | Inbound RfP approval → linked `pacs.008` | `TestSIT_RfPLifecycle` | Links generated `UETR` and settles funds | Yes |
| US-019 | BR-013 | RfP reject, partial payment & auto-expiry | `TestSIT_RfPLifecycle` | Supports `PARTIAL` pay; `/api/v1/rfp/expire` marks overdue RfPs | Yes |
| US-020 | BR-014 | Outbound return (`pacs.004`) | `TestSIT_ReturnsRecallsAndRFI` | Debits returner, emits `pacs.004`, receives `ACSC` | Yes |
| US-021 | BR-015 | Inbound return auto-linking & recall closure | `channel.handleInboundReturn` | Credits original sender and closes open recall | Yes (implemented) |
| US-022 | BR-016 | FedNow return reason code & amount rules | `TestValidateReturnCode_FedNowVsRTP` | Rejects `AM09` on FedNow; allows `CUST`; enforces `<= original` | Yes |
| US-023 | BR-016 | RTP return reason code & amount rules | `TestValidateReturnCode_FedNowVsRTP` | Allows `AM09` on RTP; enforces `<= original` | Yes |
| US-024 | BR-017 | RFI (`camt.026` / `camt.028`) | `TestSIT_ReturnsRecallsAndRFI` | Opens case & transitions to `RESPONDED` | Yes |
| US-025 | BR-018 | Recall (`camt.056` / `camt.029`) | `TestSIT_ReturnsRecallsAndRFI` | Opens recall case & resolves `CLOSED_ACCEPTED` | Yes |
| US-026 | BR-019 | Ad-hoc & automated `pacs.028` inquiry | `TestSIT_OutboundExceptions_RJCTCompensationAndTimeoutPacs028`, `channel.handleStatusInquiry` | Resolves status from gateway journal | Yes |
| US-027 | BR-020 | Intraday balance monitoring (`camt.052`) | `TestSIT_LiquidityReconDirectoryAliasAndDisputes` | Balance `$8M` triggers `RED` threshold alert | Yes |
| US-028 | BR-021 | `camt.054` advisories & `pacs.009` top-up | `TestSIT_LiquidityReconDirectoryAliasAndDisputes` | Updates liquidity position and settles transfer | Yes |
| US-029 | BR-022 | EOD `camt.053` 3-way GL reconciliation | `TestSIT_LiquidityReconDirectoryAliasAndDisputes`, `TestSIT_TemporalWorkflows` | Compares Hub vs GL vs Statement (`balanced: true`) | Yes |
| US-030 | BR-023 | Participant directory sync & pre-validation | `TestSIT_LiquidityReconDirectoryAliasAndDisputes` | Validates RTN eligibility & flags `999999999` ineligible | Yes |
| US-031 | BR-024 | Alias/proxy account lookup | `TestSIT_LiquidityReconDirectoryAliasAndDisputes` | Resolves `alice@example.com` with active consent | Yes |
| US-032 | BR-025 | Tiered velocity/dollar limits ($10M cap) | `TestSIT_ScreeningAndLimitsExceptions` | Rejects `>$25K` consumer & `>$10M` network cap with `AM02` | Yes |
| US-033 | BR-025 | Reg E vs UCC 4A dispute workflows | `TestSIT_LiquidityReconDirectoryAliasAndDisputes` | Sets statutory due window (10 days for `REG_E`) | Yes |
| US-034 | BR-026 | Notifications & immutable WORM audit trail | `TestSIT_OutboundHappyPath_SmartRoutingAndIdempotency`, `TestSIT_BrokerDedupRetryAndDLQ` | Audit trail persisted; poison broker msgs routed to DLQ | Yes |
| US-035 | BR-027 | Observability, tracing (`X-Trace-ID`/`UETR`) | `middleware.TraceAndLog` | Propagates trace ID & structured JSON logs | Yes (metrics/OTel live on MacBook) |
| US-036 | BR-028 | End-to-end SIT & runnable packaging | `go build ./... && go test -v ./...` | All packages compile and all tests pass | Yes (Docker Compose live stack pending local MacBook run) |
