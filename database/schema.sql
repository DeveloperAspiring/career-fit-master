-- OpenDART | Phase 1 · MySQL 8.0.36+ / InnoDB · 검토 전용, 실행 미승인
-- 비어 있는 전용 스키마를 전제로 한다. V2 테이블과 Spring Batch 메타데이터는 이 파일의 범위 밖이다.
-- 모든 FK는 후행 선언한다. 활성 범위는 PRIMARY이며 SECONDARY는 호환 정의다.
-- UTC DATETIME(6), SHA-256 원시 32바이트. FK 삭제·갱신 연쇄 없음.

-- 1 · 연결 / 서비스 기업과 검증된 법인의 연결
CREATE TABLE `dart_company_link` (
  `link_id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '연결이력',
  `company_id` BIGINT NOT NULL COMMENT '서비스기업논리키',
  `provider` VARCHAR(64) NOT NULL COMMENT '공급처',
  `namespace` VARCHAR(16) NOT NULL COMMENT '실제자료구분',
  `external_id` VARCHAR(180) NOT NULL COMMENT '승인당시외부키',
  `corp_code` VARCHAR(8) NOT NULL COMMENT '공시법인',
  `identity_ref` VARCHAR(512) NOT NULL COMMENT '등록증빙버전',
  `evidence_ref` VARCHAR(512) NOT NULL COMMENT '공식증빙',
  `verified_by` VARCHAR(64) NOT NULL COMMENT '승인자',
  `verified_at` DATETIME(6) NOT NULL COMMENT '승인시각',
  `revoked_at` DATETIME(6) NULL COMMENT '해제시각',
  `revoked_by` VARCHAR(64) NULL COMMENT '해제자',
  `revoke_reason` VARCHAR(255) NULL COMMENT '해제사유',
  `active_key` TINYINT GENERATED ALWAYS AS (CASE WHEN `revoked_at` IS NULL THEN 1 ELSE NULL END) STORED COMMENT '조건 충족 시 1, 그 외 NULL',
  PRIMARY KEY (`link_id`),
  UNIQUE KEY `uq_01_01` (`company_id`, `active_key`),
  KEY `ix_01_01` (`corp_code`, `revoked_at`),
  CONSTRAINT `ck_01_01` CHECK (`corp_code` REGEXP '^[0-9]{8}$'),
  CONSTRAINT `ck_01_02` CHECK (`namespace` = 'REAL'),
  CONSTRAINT `ck_01_03` CHECK ((`revoked_at` IS NULL AND `revoked_by` IS NULL AND `revoke_reason` IS NULL) OR (`revoked_at` IS NOT NULL AND `revoked_by` IS NOT NULL AND `revoke_reason` IS NOT NULL AND `revoked_at` >= `verified_at`))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='서비스 기업과 검증된 법인의 연결';

-- 2 · 수집 / 공시 수집 실행
CREATE TABLE `dart_collection_batch` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '수집실행',
  `request_key` BINARY(32) NOT NULL COMMENT '실행요청멱등키',
  `started_at` DATETIME(6) NOT NULL COMMENT '시작',
  `ended_at` DATETIME(6) NULL COMMENT '종료',
  `state` VARCHAR(16) NOT NULL COMMENT '수집상태',
  `scope_ref` VARCHAR(512) NOT NULL COMMENT '범위와페이지명세',
  `expected_pages` INT UNSIGNED NULL COMMENT '예상페이지수',
  `received_pages` INT UNSIGNED NOT NULL COMMENT '확보페이지수',
  `failure_code` VARCHAR(64) NULL COMMENT '실패사유',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_02_01` (`request_key`),
  KEY `ix_02_01` (`state`, `started_at`),
  CONSTRAINT `ck_02_01` CHECK (`state` IN ('RUNNING','COMPLETE','PARTIAL','FAILED')),
  CONSTRAINT `ck_02_02` CHECK ((`state` = 'RUNNING') = (`ended_at` IS NULL)),
  CONSTRAINT `ck_02_03` CHECK (`ended_at` IS NULL OR `ended_at` >= `started_at`),
  CONSTRAINT `ck_02_04` CHECK (`state` <> 'COMPLETE' OR (`expected_pages` IS NOT NULL AND `expected_pages` = `received_pages`))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='공시 수집 실행';

-- 3 · 수집 / 공시 접수와 정정 관계
CREATE TABLE `dart_report` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '보고서',
  `corp_code` VARCHAR(8) NOT NULL COMMENT '공시법인',
  `receipt_no` VARCHAR(14) NOT NULL COMMENT '접수번호',
  `report_name` VARCHAR(512) NOT NULL COMMENT '보고서명',
  `kind` VARCHAR(32) NOT NULL COMMENT '공시유형',
  `source_url` VARCHAR(2048) NULL COMMENT '공개원문주소',
  `release_date` DATE NULL COMMENT '발표일',
  `change_type` VARCHAR(16) NOT NULL COMMENT '정정철회구분',
  `previous_receipt_no` VARCHAR(14) NULL COMMENT '원공시접수번호',
  `previous_report_id` BIGINT NULL COMMENT '검증된원공시',
  `current_version_id` BIGINT NULL COMMENT '현재원문버전',
  `state` VARCHAR(16) NOT NULL COMMENT '처리판정',
  `reason_code` VARCHAR(64) NULL COMMENT '판정근거',
  `sequence_map` JSON NULL COMMENT '공시순번별사건ID목록',
  `updated_at` DATETIME(6) NOT NULL COMMENT '판정시각',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_03_01` (`receipt_no`),
  UNIQUE KEY `uq_03_02` (`corp_code`, `id`),
  UNIQUE KEY `uq_03_03` (`corp_code`, `id`, `receipt_no`),
  KEY `ix_03_01` (`corp_code`, `release_date`),
  KEY `ix_03_02` (`corp_code`, `previous_report_id`, `previous_receipt_no`),
  KEY `ix_03_03` (`id`, `current_version_id`),
  CONSTRAINT `ck_03_01` CHECK (`corp_code` REGEXP '^[0-9]{8}$'),
  CONSTRAINT `ck_03_02` CHECK (`receipt_no` REGEXP '^[0-9]{14}$'),
  CONSTRAINT `ck_03_03` CHECK (`previous_receipt_no` IS NULL OR `previous_receipt_no` REGEXP '^[0-9]{14}$'),
  CONSTRAINT `ck_03_04` CHECK (`change_type` IN ('ORIGINAL','CORRECTION','WITHDRAWAL')),
  CONSTRAINT `ck_03_05` CHECK (`state` IN ('PENDING','VALID','HELD','SUPERSEDED','WITHDRAWN','BLOCKED')),
  CONSTRAINT `ck_03_06` CHECK (`previous_report_id` IS NULL OR (`previous_receipt_no` IS NOT NULL AND `previous_receipt_no` <> `receipt_no`)),
  CONSTRAINT `ck_03_07` CHECK (`change_type` <> 'ORIGINAL' OR (`previous_report_id` IS NULL AND `previous_receipt_no` IS NULL)),
  CONSTRAINT `ck_03_08` CHECK (`state` <> 'VALID' OR (`current_version_id` IS NOT NULL AND (`change_type` = 'ORIGINAL' OR `previous_report_id` IS NOT NULL))),
  CONSTRAINT `ck_03_09` CHECK (`sequence_map` IS NULL OR JSON_TYPE(`sequence_map`) = 'OBJECT')
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='공시 접수와 정정 관계';

-- 4 · 수집 / 불변 원문과 권한의 현재 판정
CREATE TABLE `dart_document_version` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '원문버전',
  `corp_code` VARCHAR(8) NOT NULL COMMENT '법인',
  `report_id` BIGINT NOT NULL COMMENT '보고서',
  `content_hash` BINARY(32) NOT NULL COMMENT '검증한접수번호XML바이트지문',
  `archive_hash` BINARY(32) NOT NULL COMMENT '보존ZIP지문',
  `original_ref` VARCHAR(512) NOT NULL COMMENT '불변원문위치',
  `as_of` DATE NULL COMMENT '기준일',
  `period_start` DATE NULL COMMENT '기간시작',
  `period_end` DATE NULL COMMENT '기간종료',
  `rights_state` VARCHAR(16) NOT NULL COMMENT '권한상태',
  `rights_version` BIGINT NOT NULL COMMENT '권한버전',
  `rights_ref` VARCHAR(512) NULL COMMENT '권한증빙',
  `rights_scope` JSON NOT NULL COMMENT '용도별허용근거',
  `rights_checked_at` DATETIME(6) NULL COMMENT '확인시각',
  `rights_until` DATETIME(6) NULL COMMENT '만료',
  `created_at` DATETIME(6) NOT NULL COMMENT '버전생성',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_04_01` (`report_id`, `content_hash`),
  UNIQUE KEY `uq_04_02` (`report_id`, `id`),
  UNIQUE KEY `uq_04_03` (`corp_code`, `id`),
  KEY `ix_04_01` (`rights_state`, `rights_until`),
  KEY `ix_04_02` (`corp_code`, `report_id`),
  CONSTRAINT `ck_04_01` CHECK (`corp_code` REGEXP '^[0-9]{8}$'),
  CONSTRAINT `ck_04_02` CHECK (`period_end` IS NULL OR `period_start` IS NULL OR `period_start` <= `period_end`),
  CONSTRAINT `ck_04_03` CHECK (`rights_state` IN ('UNKNOWN','ALLOWED','RESTRICTED','REVOKED')),
  CONSTRAINT `ck_04_04` CHECK (`rights_version` > 0 AND JSON_TYPE(`rights_scope`) = 'OBJECT'),
  CONSTRAINT `ck_04_05` CHECK (`rights_state` <> 'ALLOWED' OR (`rights_checked_at` IS NOT NULL AND `rights_ref` IS NOT NULL))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='불변 원문과 권한의 현재 판정';

-- 5 · 수집 / 수집 실행별 대상과 취득 판정
CREATE TABLE `dart_collection_item` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '수집항목',
  `batch_id` BIGINT NOT NULL COMMENT '배치',
  `target_key` VARCHAR(180) NOT NULL COMMENT '수집대상키',
  `corp_code` VARCHAR(8) NULL COMMENT '요청법인',
  `receipt_no` VARCHAR(14) NULL COMMENT '관찰접수번호',
  `version_id` BIGINT NULL COMMENT '수집버전',
  `attempted_at` DATETIME(6) NOT NULL COMMENT '시도시각',
  `acquired_at` DATETIME(6) NULL COMMENT '실제취득시각',
  `response_code` VARCHAR(32) NULL COMMENT '공급처상태',
  `state` VARCHAR(16) NOT NULL COMMENT '수집결과',
  `reason_code` VARCHAR(64) NULL COMMENT '실패또는보류사유',
  `archive_hash` BINARY(32) NULL COMMENT '취득한ZIP지문',
  `rights_version` BIGINT NULL COMMENT '취득시점권한버전',
  `next_retry_at` DATETIME(6) NULL COMMENT '재수집예정',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_05_01` (`batch_id`, `target_key`),
  KEY `ix_05_01` (`state`, `next_retry_at`),
  KEY `ix_05_02` (`receipt_no`, `attempted_at`),
  KEY `ix_05_03` (`corp_code`, `version_id`),
  CONSTRAINT `ck_05_01` CHECK (`corp_code` IS NULL OR `corp_code` REGEXP '^[0-9]{8}$'),
  CONSTRAINT `ck_05_02` CHECK (`receipt_no` IS NULL OR `receipt_no` REGEXP '^[0-9]{14}$'),
  CONSTRAINT `ck_05_03` CHECK (`state` IN ('PENDING','ACQUIRED','REUSED','FAILED','HELD')),
  CONSTRAINT `ck_05_04` CHECK (`version_id` IS NULL OR (`corp_code` IS NOT NULL AND `receipt_no` IS NOT NULL)),
  CONSTRAINT `ck_05_05` CHECK ((`state` IN ('ACQUIRED','REUSED')) = (`version_id` IS NOT NULL)),
  CONSTRAINT `ck_05_06` CHECK (`state` <> 'ACQUIRED' OR (`acquired_at` IS NOT NULL AND `archive_hash` IS NOT NULL)),
  CONSTRAINT `ck_05_07` CHECK (`state` NOT IN ('PENDING','FAILED','REUSED') OR `acquired_at` IS NULL)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='수집 실행별 대상과 취득 판정';

-- 6 · 배정 / 슬레이브 등록과 생존
CREATE TABLE `dart_worker_node` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '작업자',
  `stage` VARCHAR(12) NOT NULL COMMENT '담당단계',
  `node_key` VARCHAR(64) NOT NULL COMMENT '등록식별자',
  `availability` VARCHAR(16) NOT NULL COMMENT '가용상태',
  `heartbeat_at` DATETIME(6) NULL COMMENT '마지막생존',
  `heartbeat_due_at` DATETIME(6) NOT NULL COMMENT '생존확인기한',
  `reason_code` VARCHAR(64) NULL COMMENT '사유',
  `changed_at` DATETIME(6) NOT NULL COMMENT '변경시각',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_06_01` (`node_key`),
  UNIQUE KEY `uq_06_02` (`id`, `stage`),
  KEY `ix_06_01` (`stage`, `availability`, `heartbeat_due_at`),
  KEY `ix_06_02` (`availability`, `heartbeat_due_at`),
  CONSTRAINT `ck_06_01` CHECK (`stage` IN ('PRIMARY','SECONDARY')),
  CONSTRAINT `ck_06_02` CHECK (`availability` IN ('AVAILABLE','SUSPECT','ISOLATED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='슬레이브 등록과 생존';

-- 7 · 규칙 / 단계별 불변 규칙 묶음
CREATE TABLE `dart_rule_release` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '규칙묶음',
  `stage` VARCHAR(12) NOT NULL COMMENT '적용단계',
  `bundle_hash` BINARY(32) NOT NULL COMMENT '묶음지문',
  `bundle_ref` VARCHAR(512) NOT NULL COMMENT '불변규칙파일',
  `status` VARCHAR(16) NOT NULL COMMENT '배포상태',
  `created_at` DATETIME(6) NOT NULL COMMENT '생성시각',
  `released_at` DATETIME(6) NULL COMMENT '배포시각',
  `active_key` TINYINT GENERATED ALWAYS AS (CASE WHEN `status` = 'ACTIVE' THEN 1 ELSE NULL END) STORED COMMENT '조건 충족 시 1, 그 외 NULL',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_07_01` (`stage`, `bundle_hash`),
  UNIQUE KEY `uq_07_02` (`id`, `stage`),
  UNIQUE KEY `uq_07_03` (`stage`, `active_key`),
  CONSTRAINT `ck_07_01` CHECK (`stage` IN ('PRIMARY','SECONDARY')),
  CONSTRAINT `ck_07_02` CHECK (`status` IN ('DRAFT','ACTIVE','RETIRED','REVOKED')),
  CONSTRAINT `ck_07_03` CHECK (`status` <> 'ACTIVE' OR `released_at` IS NOT NULL)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='단계별 불변 규칙 묶음';

-- 8 · 배정 / 원문별 처리 목표와 재시도 예산
CREATE TABLE `dart_refinement_task` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '작업',
  `corp_code` VARCHAR(8) NOT NULL COMMENT '법인',
  `version_id` BIGINT NOT NULL COMMENT '원문버전',
  `stage` VARCHAR(12) NOT NULL COMMENT '정제단계',
  `input_result_id` BIGINT NULL COMMENT '호환용선행채택결과',
  `input_stage` VARCHAR(12) NULL COMMENT '선행채택단계',
  `input_validity_version` BIGINT NULL COMMENT '고정한선행효력버전',
  `input_hash` BINARY(32) NOT NULL COMMENT '전체입력지문',
  `input_manifest_ref` VARCHAR(512) NOT NULL COMMENT '기준보고서와설정명세',
  `release_id` BIGINT NOT NULL COMMENT '고정규칙버전',
  `policy_version` VARCHAR(64) NOT NULL COMMENT '복구정책버전',
  `status` VARCHAR(16) NOT NULL COMMENT '현재작업상태',
  `state_version` BIGINT NOT NULL COMMENT '상태변경순번',
  `changed_at` DATETIME(6) NOT NULL COMMENT '상태변경',
  `reason_code` VARCHAR(64) NULL COMMENT '사유',
  `is_current` TINYINT NOT NULL COMMENT '현행처리목표',
  `lease_epoch` BIGINT NOT NULL COMMENT '최종임대번호',
  `failure_count` INT UNSIGNED NOT NULL COMMENT '실패누계',
  `failure_limit` INT UNSIGNED NOT NULL COMMENT '현재실패한도',
  `next_retry_at` DATETIME(6) NULL COMMENT '자동재시도시각',
  `current_key` TINYINT GENERATED ALWAYS AS (CASE WHEN `is_current` = 1 THEN 1 ELSE NULL END) STORED COMMENT '조건 충족 시 1, 그 외 NULL',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_08_01` (`version_id`, `stage`, `input_hash`),
  UNIQUE KEY `uq_08_02` (`version_id`, `stage`, `current_key`),
  UNIQUE KEY `uq_08_03` (`corp_code`, `id`),
  UNIQUE KEY `uq_08_04` (`id`, `stage`),
  UNIQUE KEY `uq_08_05` (`id`, `input_hash`),
  UNIQUE KEY `uq_08_06` (`corp_code`, `version_id`, `id`, `stage`),
  KEY `ix_08_01` (`stage`, `is_current`, `status`, `next_retry_at`),
  KEY `ix_08_02` (`input_result_id`, `is_current`),
  KEY `ix_08_03` (`release_id`, `stage`),
  KEY `ix_08_04` (`corp_code`, `version_id`, `input_result_id`, `input_stage`),
  CONSTRAINT `ck_08_01` CHECK (`corp_code` REGEXP '^[0-9]{8}$'),
  CONSTRAINT `ck_08_02` CHECK (`stage` IN ('PRIMARY','SECONDARY')),
  CONSTRAINT `ck_08_03` CHECK ((`stage` = 'PRIMARY' AND `input_result_id` IS NULL AND `input_stage` IS NULL AND `input_validity_version` IS NULL) OR (`stage` = 'SECONDARY' AND `input_result_id` IS NOT NULL AND `input_stage` IS NOT NULL AND `input_stage` = 'PRIMARY' AND `input_validity_version` IS NOT NULL AND `input_validity_version` > 0)),
  CONSTRAINT `ck_08_04` CHECK (`status` IN ('READY','RUNNING','FAILED','HELD','DONE')),
  CONSTRAINT `ck_08_05` CHECK (`is_current` IN (0,1) AND `state_version` > 0 AND `lease_epoch` >= 0 AND `failure_limit` > 0),
  CONSTRAINT `ck_08_06` CHECK ((`status` = 'FAILED' AND `is_current` = 1) = (`next_retry_at` IS NOT NULL)),
  CONSTRAINT `ck_08_07` CHECK (`status` NOT IN ('FAILED','HELD') OR `reason_code` IS NOT NULL),
  CONSTRAINT `ck_08_08` CHECK (`is_current` = 0 OR `status` NOT IN ('READY','RUNNING','FAILED') OR `failure_count` < `failure_limit`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='원문별 처리 목표와 재시도 예산';

-- 9 · 배정 / 슬레이브 임대별 실행 이력
CREATE TABLE `dart_refinement_attempt` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '실행겸배정ID',
  `task_id` BIGINT NOT NULL COMMENT '작업',
  `stage` VARCHAR(12) NOT NULL COMMENT '작업단계',
  `worker_id` BIGINT NOT NULL COMMENT '임대작업자',
  `lease_epoch` BIGINT NOT NULL COMMENT '임대번호',
  `state` VARCHAR(24) NOT NULL COMMENT '실행상태',
  `assigned_at` DATETIME(6) NOT NULL COMMENT '배정',
  `accept_by` DATETIME(6) NOT NULL COMMENT '수락기한',
  `accepted_at` DATETIME(6) NULL COMMENT '수락시각',
  `started_at` DATETIME(6) NULL COMMENT '시작',
  `lease_until` DATETIME(6) NOT NULL COMMENT '임대종료',
  `progress_seq` BIGINT NOT NULL COMMENT '진행순번',
  `substep` VARCHAR(64) NULL COMMENT '하위단계',
  `progress_at` DATETIME(6) NULL COMMENT '마지막진행',
  `progress_due_at` DATETIME(6) NULL COMMENT '무진행기한',
  `run_until` DATETIME(6) NULL COMMENT '총실행기한',
  `ended_at` DATETIME(6) NULL COMMENT '종료',
  `reason_code` VARCHAR(64) NULL COMMENT '종료사유',
  `resume_checkpoint_id` BIGINT NULL COMMENT '이전CP2',
  `resume_point` VARCHAR(8) NULL COMMENT '재개대상종류',
  `job_execution_id` BIGINT NULL COMMENT '배치작업추적',
  `step_execution_id` BIGINT NULL COMMENT '배치단계추적',
  `open_key` TINYINT GENERATED ALWAYS AS (CASE WHEN `state` IN ('ASSIGNED','EXECUTING','VERIFYING') THEN 1 ELSE NULL END) STORED COMMENT '조건 충족 시 1, 그 외 NULL',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_09_01` (`task_id`, `lease_epoch`),
  UNIQUE KEY `uq_09_02` (`task_id`, `open_key`),
  UNIQUE KEY `uq_09_03` (`task_id`, `id`),
  UNIQUE KEY `uq_09_04` (`id`, `stage`),
  UNIQUE KEY `uq_09_05` (`worker_id`, `id`, `lease_epoch`),
  KEY `ix_09_01` (`state`, `accept_by`),
  KEY `ix_09_02` (`state`, `lease_until`),
  KEY `ix_09_03` (`state`, `progress_due_at`),
  KEY `ix_09_04` (`state`, `run_until`),
  KEY `ix_09_05` (`task_id`, `stage`),
  KEY `ix_09_06` (`worker_id`, `stage`),
  KEY `ix_09_07` (`task_id`, `resume_checkpoint_id`, `resume_point`),
  CONSTRAINT `ck_09_01` CHECK (`stage` IN ('PRIMARY','SECONDARY')),
  CONSTRAINT `ck_09_02` CHECK ((`resume_checkpoint_id` IS NULL AND `resume_point` IS NULL) OR (`resume_checkpoint_id` IS NOT NULL AND `resume_point` IS NOT NULL AND `resume_point` = 'CP2')),
  CONSTRAINT `ck_09_03` CHECK (`state` IN ('ASSIGNED','EXECUTING','VERIFYING','REPORTED_ERROR','TIMED_OUT','REJECTED','REVOKED','SUCCEEDED')),
  CONSTRAINT `ck_09_04` CHECK (`lease_epoch` > 0 AND `progress_seq` >= 0 AND `accept_by` > `assigned_at` AND `lease_until` > `assigned_at`),
  CONSTRAINT `ck_09_05` CHECK ((`state` IN ('ASSIGNED','EXECUTING','VERIFYING')) = (`ended_at` IS NULL)),
  CONSTRAINT `ck_09_06` CHECK (`state` <> 'ASSIGNED' OR (`accepted_at` IS NULL AND `started_at` IS NULL)),
  CONSTRAINT `ck_09_07` CHECK (`state` NOT IN ('EXECUTING','VERIFYING','SUCCEEDED') OR (`accepted_at` IS NOT NULL AND `accepted_at` < `accept_by` AND `started_at` IS NOT NULL AND `started_at` >= `accepted_at` AND `progress_due_at` IS NOT NULL AND `run_until` IS NOT NULL)),
  CONSTRAINT `ck_09_08` CHECK (`ended_at` IS NULL OR `ended_at` >= `assigned_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='슬레이브 임대별 실행 이력';

-- 10 · 복구 / 인증된 슬레이브 보고의 최초 판정
CREATE TABLE `dart_worker_receipt` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '수신기록',
  `attempt_id` BIGINT NOT NULL COMMENT '배정ID',
  `worker_id` BIGINT NOT NULL COMMENT '송신작업자',
  `lease_epoch` BIGINT NOT NULL COMMENT '임대번호',
  `message_id` VARCHAR(64) NOT NULL COMMENT '작업자내메시지키',
  `message_type` VARCHAR(16) NOT NULL COMMENT '보고종류',
  `payload_hash` BINARY(32) NOT NULL COMMENT '봉투와본문지문',
  `received_at` DATETIME(6) NOT NULL COMMENT '수신',
  `decision` VARCHAR(16) NOT NULL COMMENT '수신판정',
  `decided_at` DATETIME(6) NOT NULL COMMENT '판정시각',
  `reason_code` VARCHAR(64) NULL COMMENT '판정근거',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_10_01` (`worker_id`, `message_id`),
  UNIQUE KEY `uq_10_02` (`attempt_id`, `id`),
  UNIQUE KEY `uq_10_03` (`attempt_id`, `id`, `message_type`, `decision`),
  KEY `ix_10_01` (`decision`, `received_at`),
  KEY `ix_10_02` (`worker_id`, `attempt_id`, `lease_epoch`),
  CONSTRAINT `ck_10_01` CHECK (`message_type` IN ('ACCEPT','PROGRESS','ERROR','CHECKPOINT','SUBMIT')),
  CONSTRAINT `ck_10_02` CHECK (`decision` IN ('ACCEPTED','REJECTED','STALE') AND `decided_at` >= `received_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='인증된 슬레이브 보고의 최초 판정';

-- 11 · 복구 / 검증된 중간본 또는 미채택 후보
CREATE TABLE `dart_checkpoint` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '산출물',
  `task_id` BIGINT NOT NULL COMMENT '작업',
  `attempt_id` BIGINT NOT NULL COMMENT '생성실행',
  `receipt_id` BIGINT NOT NULL COMMENT '원보고',
  `receipt_type` VARCHAR(16) NOT NULL COMMENT '접수보고유형',
  `receipt_decision` VARCHAR(16) NOT NULL COMMENT '필수수신판정',
  `point` VARCHAR(8) NOT NULL COMMENT '확정지점',
  `ordinal` INT UNSIGNED NOT NULL COMMENT '하위순번',
  `substep` VARCHAR(64) NOT NULL COMMENT '하위단계',
  `input_hash` BINARY(32) NOT NULL COMMENT '입력지문',
  `artifact_ref` VARCHAR(512) NOT NULL COMMENT '불변파일',
  `artifact_hash` BINARY(32) NOT NULL COMMENT '산출물지문',
  `format_version` VARCHAR(64) NOT NULL COMMENT '출력형식버전',
  `created_at` DATETIME(6) NOT NULL COMMENT '생성',
  `validated_at` DATETIME(6) NULL COMMENT '검증시각',
  `state` VARCHAR(16) NOT NULL COMMENT '사용상태',
  `reason_code` VARCHAR(64) NULL COMMENT '사유',
  `verify_failures` INT UNSIGNED NOT NULL COMMENT '검증실패누계',
  `verify_limit` INT UNSIGNED NOT NULL COMMENT '검증실패한도',
  `next_verify_at` DATETIME(6) NULL COMMENT '다음검증',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_11_01` (`receipt_id`),
  UNIQUE KEY `uq_11_02` (`attempt_id`, `point`, `ordinal`),
  UNIQUE KEY `uq_11_03` (`task_id`, `id`, `point`),
  UNIQUE KEY `uq_11_04` (`task_id`, `attempt_id`, `id`),
  UNIQUE KEY `uq_11_05` (`task_id`, `attempt_id`, `id`, `point`),
  KEY `ix_11_01` (`state`, `next_verify_at`),
  KEY `ix_11_02` (`task_id`, `point`, `state`, `created_at`),
  KEY `ix_11_03` (`task_id`, `input_hash`),
  KEY `ix_11_04` (`attempt_id`, `receipt_id`, `receipt_type`, `receipt_decision`),
  CONSTRAINT `ck_11_01` CHECK ((`point` = 'CP2' AND `ordinal` > 0 AND `state` IN ('REUSABLE','INVALID') AND `verify_limit` = 0 AND `verify_failures` = 0) OR (`point` = 'CP3' AND `ordinal` = 0 AND `state` IN ('PENDING','ACCEPTED','REJECTED','HELD','INVALID') AND `verify_limit` > 0)),
  CONSTRAINT `ck_11_02` CHECK (`state` NOT IN ('REUSABLE','ACCEPTED') OR `validated_at` IS NOT NULL),
  CONSTRAINT `ck_11_03` CHECK (`next_verify_at` IS NULL OR (`point` = 'CP3' AND `state` = 'PENDING')),
  CONSTRAINT `ck_11_04` CHECK (`state` <> 'PENDING' OR `verify_failures` < `verify_limit`),
  CONSTRAINT `ck_11_05` CHECK (`receipt_decision` = 'ACCEPTED' AND ((`point` = 'CP2' AND `receipt_type` = 'CHECKPOINT') OR (`point` = 'CP3' AND `receipt_type` = 'SUBMIT')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='검증된 중간본 또는 미채택 후보';

-- 12 · 복구 / 후보별 마스터 검증 시도
CREATE TABLE `dart_verification_attempt` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '검증ID',
  `task_id` BIGINT NOT NULL COMMENT '작업',
  `attempt_id` BIGINT NOT NULL COMMENT '제출실행',
  `checkpoint_id` BIGINT NOT NULL COMMENT 'CP3후보',
  `point` VARCHAR(8) NOT NULL COMMENT '후보종류',
  `verify_epoch` BIGINT NOT NULL COMMENT '검증권한번호',
  `verifier_id` VARCHAR(64) NOT NULL COMMENT '검증주체',
  `started_at` DATETIME(6) NOT NULL COMMENT '검증시작',
  `verify_until` DATETIME(6) NOT NULL COMMENT '검증기한',
  `ended_at` DATETIME(6) NULL COMMENT '검증종료',
  `state` VARCHAR(16) NOT NULL COMMENT '검증판정',
  `reason_code` VARCHAR(64) NULL COMMENT '근거코드',
  `validation_ref` VARCHAR(512) NULL COMMENT '검증자료위치',
  `open_key` TINYINT GENERATED ALWAYS AS (CASE WHEN `state` = 'VERIFYING' THEN 1 ELSE NULL END) STORED COMMENT '조건 충족 시 1, 그 외 NULL',
  `pass_key` TINYINT GENERATED ALWAYS AS (CASE WHEN `state` = 'PASSED' THEN 1 ELSE NULL END) STORED COMMENT '조건 충족 시 1, 그 외 NULL',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_12_01` (`checkpoint_id`, `pass_key`),
  UNIQUE KEY `uq_12_02` (`checkpoint_id`, `verify_epoch`),
  UNIQUE KEY `uq_12_03` (`checkpoint_id`, `open_key`),
  UNIQUE KEY `uq_12_04` (`task_id`, `attempt_id`, `id`, `state`),
  UNIQUE KEY `uq_12_05` (`task_id`, `attempt_id`, `checkpoint_id`, `id`),
  KEY `ix_12_01` (`state`, `verify_until`),
  KEY `ix_12_02` (`task_id`, `attempt_id`, `checkpoint_id`, `point`),
  CONSTRAINT `ck_12_01` CHECK (`point` = 'CP3' AND `verify_epoch` > 0 AND `verify_until` > `started_at`),
  CONSTRAINT `ck_12_02` CHECK (`state` IN ('VERIFYING','PASSED','ERROR','EXPIRED','REJECTED','REVOKED')),
  CONSTRAINT `ck_12_03` CHECK ((`state` = 'VERIFYING') = (`ended_at` IS NULL)),
  CONSTRAINT `ck_12_04` CHECK (`ended_at` IS NULL OR `ended_at` >= `started_at`),
  CONSTRAINT `ck_12_05` CHECK (`state` <> 'PASSED' OR (`ended_at` IS NOT NULL AND `ended_at` < `verify_until` AND `validation_ref` IS NOT NULL))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='후보별 마스터 검증 시도';

-- 13 · 배정 / 작업당 채택 결과와 별도 효력
CREATE TABLE `dart_refinement_result` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '채택ID',
  `corp_code` VARCHAR(8) NOT NULL COMMENT '법인',
  `version_id` BIGINT NOT NULL COMMENT '원문버전',
  `stage` VARCHAR(12) NOT NULL COMMENT '정제단계',
  `task_id` BIGINT NOT NULL COMMENT '작업',
  `attempt_id` BIGINT NOT NULL COMMENT '채택실행',
  `verification_id` BIGINT NOT NULL COMMENT '통과검증',
  `verification_state` VARCHAR(16) NOT NULL COMMENT '채택필수판정',
  `result_ref` VARCHAR(512) NOT NULL COMMENT '불변결과경로',
  `result_hash` BINARY(32) NOT NULL COMMENT '결과지문',
  `format_version` VARCHAR(64) NOT NULL COMMENT '출력형식',
  `evidence_ref` VARCHAR(512) NOT NULL COMMENT '필드별근거와원문좌표',
  `model_trace_ref` VARCHAR(512) NULL COMMENT '별도모델판정근거',
  `accepted_at` DATETIME(6) NOT NULL COMMENT '채택시각',
  `validity` VARCHAR(16) NOT NULL COMMENT '효력상태',
  `validity_version` BIGINT NOT NULL COMMENT '효력버전',
  `validity_changed_at` DATETIME(6) NOT NULL COMMENT '효력변경',
  `reason_code` VARCHAR(64) NULL COMMENT '차단사유',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_13_01` (`task_id`),
  UNIQUE KEY `uq_13_02` (`attempt_id`),
  UNIQUE KEY `uq_13_03` (`verification_id`),
  UNIQUE KEY `uq_13_04` (`corp_code`, `id`),
  UNIQUE KEY `uq_13_05` (`corp_code`, `version_id`, `id`, `stage`),
  UNIQUE KEY `uq_13_06` (`task_id`, `attempt_id`, `id`),
  KEY `ix_13_01` (`validity`, `validity_changed_at`),
  KEY `ix_13_02` (`corp_code`, `version_id`, `task_id`, `stage`),
  KEY `ix_13_03` (`task_id`, `attempt_id`, `verification_id`, `verification_state`),
  CONSTRAINT `ck_13_01` CHECK (`corp_code` REGEXP '^[0-9]{8}$'),
  CONSTRAINT `ck_13_02` CHECK (`stage` IN ('PRIMARY','SECONDARY')),
  CONSTRAINT `ck_13_03` CHECK (`verification_state` = 'PASSED'),
  CONSTRAINT `ck_13_04` CHECK (`validity` IN ('VALID','BLOCKED','INVALID') AND `validity_version` > 0),
  CONSTRAINT `ck_13_05` CHECK (`validity` = 'VALID' OR `reason_code` IS NOT NULL)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='작업당 채택 결과와 별도 효력';

-- 14 · 복구 / 복구·운영 조치와 재전달 감사
CREATE TABLE `dart_recovery_event` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '사건기록',
  `task_id` BIGINT NULL COMMENT '작업',
  `state_version` BIGINT NULL COMMENT '작업전이순번',
  `attempt_id` BIGINT NULL COMMENT '실행',
  `worker_id` BIGINT NULL COMMENT '해당슬레이브',
  `receipt_id` BIGINT NULL COMMENT '수신',
  `checkpoint_id` BIGINT NULL COMMENT '중간본또는후보',
  `verification_id` BIGINT NULL COMMENT '검증',
  `result_id` BIGINT NULL COMMENT '채택결과',
  `event_type` VARCHAR(32) NOT NULL COMMENT '사건유형',
  `actor_type` VARCHAR(16) NOT NULL COMMENT '감지주체종류',
  `actor_id` VARCHAR(64) NOT NULL COMMENT '감지주체식별',
  `recorded_at` DATETIME(6) NOT NULL COMMENT 'DB기록시각',
  `reason_code` VARCHAR(64) NOT NULL COMMENT '사유코드',
  `before_state` VARCHAR(32) NULL COMMENT '전이전',
  `after_state` VARCHAR(32) NULL COMMENT '전이후',
  `checkpoint_point` VARCHAR(8) NULL COMMENT '확정지점',
  `resume_from` VARCHAR(8) NULL COMMENT '재개위치',
  `next_action` VARCHAR(64) NULL COMMENT '후속조치',
  `due_at` DATETIME(6) NULL COMMENT '판정또는재전송기한',
  `observed_at` DATETIME(6) NULL COMMENT '관측시각',
  `observed_progress` BIGINT NULL COMMENT '관측진척',
  `evidence_ref` VARCHAR(512) NULL COMMENT '증빙위치',
  `action_id` VARCHAR(64) NULL COMMENT '운영조치멱등키',
  `approved_by` VARCHAR(64) NULL COMMENT '승인자',
  `allowance_scope` VARCHAR(16) NULL COMMENT '추가시도종류',
  `extra_attempts` INT UNSIGNED NULL COMMENT '추가허용량',
  `cause_event_id` BIGINT NULL COMMENT '원통지요청',
  `target_kind` VARCHAR(32) NULL COMMENT '대상종류',
  `target_id` BIGINT NULL COMMENT '대상',
  `target_version` BIGINT NULL COMMENT '대상버전',
  `operation` VARCHAR(16) NULL COMMENT '게시또는차단',
  `destination` VARCHAR(64) NULL COMMENT '수신처',
  `request_key` TINYINT GENERATED ALWAYS AS (CASE WHEN `event_type` = 'NOTIFY_REQUIRED' THEN 1 ELSE NULL END) STORED COMMENT '조건 충족 시 1, 그 외 NULL',
  `ack_key` TINYINT GENERATED ALWAYS AS (CASE WHEN `event_type` = 'NOTIFY_ACK' THEN 1 ELSE NULL END) STORED COMMENT '조건 충족 시 1, 그 외 NULL',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_14_01` (`task_id`, `state_version`),
  UNIQUE KEY `uq_14_02` (`action_id`),
  UNIQUE KEY `uq_14_03` (`request_key`, `target_kind`, `target_id`, `target_version`, `operation`, `destination`),
  UNIQUE KEY `uq_14_04` (`cause_event_id`, `ack_key`),
  KEY `ix_14_01` (`event_type`, `due_at`),
  KEY `ix_14_02` (`task_id`, `recorded_at`),
  KEY `ix_14_03` (`worker_id`, `recorded_at`),
  KEY `ix_14_04` (`task_id`, `attempt_id`),
  KEY `ix_14_05` (`attempt_id`, `receipt_id`),
  KEY `ix_14_06` (`task_id`, `attempt_id`, `checkpoint_id`),
  KEY `ix_14_07` (`task_id`, `attempt_id`, `checkpoint_id`, `verification_id`),
  KEY `ix_14_08` (`task_id`, `attempt_id`, `result_id`),
  CONSTRAINT `ck_14_01` CHECK (`actor_type` IN ('WORKER','MASTER','OPERATOR','COLLECTOR')),
  CONSTRAINT `ck_14_02` CHECK (`task_id` IS NOT NULL OR `worker_id` IS NOT NULL OR `event_type` IN ('NOTIFY_REQUIRED','NOTIFY_SENT','NOTIFY_FAILED','NOTIFY_ACK','NOTIFY_HELD')),
  CONSTRAINT `ck_14_03` CHECK (`attempt_id` IS NULL OR `task_id` IS NOT NULL),
  CONSTRAINT `ck_14_04` CHECK (`attempt_id` IS NOT NULL OR (`receipt_id` IS NULL AND `checkpoint_id` IS NULL AND `verification_id` IS NULL AND `result_id` IS NULL)),
  CONSTRAINT `ck_14_05` CHECK (`verification_id` IS NULL OR `checkpoint_id` IS NOT NULL),
  CONSTRAINT `ck_14_06` CHECK (`state_version` IS NULL OR (`state_version` > 0 AND `task_id` IS NOT NULL AND `after_state` IS NOT NULL)),
  CONSTRAINT `ck_14_07` CHECK (`checkpoint_point` IS NULL OR `checkpoint_point` IN ('CP0','CP1','CP2','CP3','CP4')),
  CONSTRAINT `ck_14_08` CHECK (`event_type` <> 'RELEASE_HOLD' OR (`action_id` IS NOT NULL AND `task_id` IS NOT NULL AND `approved_by` IS NOT NULL AND `evidence_ref` IS NOT NULL AND `allowance_scope` IS NOT NULL AND `allowance_scope` IN ('TASK','VERIFY') AND `extra_attempts` IS NOT NULL AND `extra_attempts` > 0)),
  CONSTRAINT `ck_14_09` CHECK (`event_type` <> 'NOTIFY_REQUIRED' OR (`target_kind` IS NOT NULL AND `target_id` IS NOT NULL AND `target_version` IS NOT NULL AND `operation` IS NOT NULL AND `operation` IN ('PUBLISH','BLOCK') AND `destination` IS NOT NULL)),
  CONSTRAINT `ck_14_10` CHECK ((`event_type` IN ('NOTIFY_SENT','NOTIFY_FAILED','NOTIFY_ACK','NOTIFY_HELD')) = (`cause_event_id` IS NOT NULL))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='복구·운영 조치와 재전달 감사';

-- 15 · 규칙 / 실행이 발견한 규칙 후보
CREATE TABLE `dart_rule_proposal` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '제안',
  `stage` VARCHAR(12) NOT NULL COMMENT '적용단계',
  `attempt_id` BIGINT NOT NULL COMMENT '발견실행',
  `rule_hash` BINARY(32) NOT NULL COMMENT '규칙지문',
  `evidence_ref` VARCHAR(512) NOT NULL COMMENT '근거위치',
  `rule_ref` VARCHAR(512) NOT NULL COMMENT '규칙원본위치',
  `status` VARCHAR(16) NOT NULL COMMENT '검토상태',
  `created_at` DATETIME(6) NOT NULL COMMENT '제안시각',
  `reviewed_at` DATETIME(6) NULL COMMENT '검토시각',
  `reviewed_by` VARCHAR(64) NULL COMMENT '검토자',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_15_01` (`attempt_id`, `rule_hash`),
  UNIQUE KEY `uq_15_02` (`id`, `stage`),
  KEY `ix_15_01` (`stage`, `status`, `created_at`),
  KEY `ix_15_02` (`attempt_id`, `stage`),
  CONSTRAINT `ck_15_01` CHECK (`stage` IN ('PRIMARY','SECONDARY')),
  CONSTRAINT `ck_15_02` CHECK (`status` IN ('PENDING','APPROVED','REJECTED','HELD')),
  CONSTRAINT `ck_15_03` CHECK (`status` <> 'APPROVED' OR (`reviewed_at` IS NOT NULL AND `reviewed_by` IS NOT NULL))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='실행이 발견한 규칙 후보';

-- 16 · 규칙 / 규칙 배포 순서
CREATE TABLE `dart_rule_release_item` (
  `release_id` BIGINT NOT NULL COMMENT '규칙묶음',
  `proposal_id` BIGINT NOT NULL COMMENT '승인제안',
  `stage` VARCHAR(12) NOT NULL COMMENT '적용단계',
  `position` INT UNSIGNED NOT NULL COMMENT '적용순번',
  PRIMARY KEY (`release_id`, `proposal_id`),
  UNIQUE KEY `uq_16_01` (`release_id`, `position`),
  KEY `ix_16_01` (`release_id`, `stage`),
  KEY `ix_16_02` (`proposal_id`, `stage`),
  CONSTRAINT `ck_16_01` CHECK (`stage` IN ('PRIMARY','SECONDARY')),
  CONSTRAINT `ck_16_02` CHECK (`position` > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='규칙 배포 순서';

-- 17 · 게시 / 법인별 내부 게시 세대
CREATE TABLE `dart_publication` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '게시본',
  `corp_code` VARCHAR(8) NOT NULL COMMENT '법인',
  `generation` BIGINT NOT NULL COMMENT '게시세대',
  `state` VARCHAR(16) NOT NULL COMMENT '게시상태',
  `manifest_hash` BINARY(32) NOT NULL COMMENT '확정입력지문',
  `issue_snapshot_ref` VARCHAR(512) NULL COMMENT '사건요약및발생일과대표근거',
  `created_at` DATETIME(6) NOT NULL COMMENT '생성시각',
  `published_at` DATETIME(6) NULL COMMENT '게시완료',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_17_01` (`corp_code`, `generation`),
  UNIQUE KEY `uq_17_02` (`corp_code`, `id`),
  CONSTRAINT `ck_17_01` CHECK (`corp_code` REGEXP '^[0-9]{8}$'),
  CONSTRAINT `ck_17_02` CHECK (`generation` > 0 AND `state` IN ('PREPARING','PUBLISHED','BLOCKED','FAILED')),
  CONSTRAINT `ck_17_03` CHECK (`state` <> 'PUBLISHED' OR `published_at` IS NOT NULL)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='법인별 내부 게시 세대';

-- 18 · 게시 / 법인별 유효 게시 포인터
CREATE TABLE `dart_publication_head` (
  `corp_code` VARCHAR(8) NOT NULL COMMENT '법인',
  `publication_id` BIGINT NULL COMMENT '현재게시',
  `updated_at` DATETIME(6) NOT NULL COMMENT '변경시각',
  PRIMARY KEY (`corp_code`),
  UNIQUE KEY `uq_18_01` (`publication_id`),
  KEY `ix_18_01` (`corp_code`, `publication_id`),
  CONSTRAINT `ck_18_01` CHECK (`corp_code` REGEXP '^[0-9]{8}$')
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='법인별 유효 게시 포인터';

-- 19 · 게시 / 게시본이 사용한 확정 결과
CREATE TABLE `dart_publication_item` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '게시항목',
  `corp_code` VARCHAR(8) NOT NULL COMMENT '법인',
  `publication_id` BIGINT NOT NULL COMMENT '게시본',
  `result_id` BIGINT NOT NULL COMMENT '근거결과',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_19_01` (`publication_id`, `result_id`),
  UNIQUE KEY `uq_19_02` (`corp_code`, `id`),
  KEY `ix_19_01` (`result_id`, `publication_id`),
  KEY `ix_19_02` (`corp_code`, `publication_id`),
  KEY `ix_19_03` (`corp_code`, `result_id`),
  CONSTRAINT `ck_19_01` CHECK (`corp_code` REGEXP '^[0-9]{8}$')
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='게시본이 사용한 확정 결과';

-- 20 · 게시 / 법인별 공시 사건 식별
CREATE TABLE `dart_issue` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '사건',
  `corp_code` VARCHAR(8) NOT NULL COMMENT '법인',
  `event_key` VARCHAR(180) NOT NULL COMMENT '동일사건키',
  `created_at` DATETIME(6) NOT NULL COMMENT '생성일시',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_20_01` (`corp_code`, `event_key`),
  UNIQUE KEY `uq_20_02` (`corp_code`, `id`),
  CONSTRAINT `ck_20_01` CHECK (`corp_code` REGEXP '^[0-9]{8}$')
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='법인별 공시 사건 식별';

-- 21 · 게시 / 게시 항목별 복수 원문 근거
CREATE TABLE `dart_issue_evidence` (
  `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '근거',
  `corp_code` VARCHAR(8) NOT NULL COMMENT '법인',
  `issue_id` BIGINT NOT NULL COMMENT '사건',
  `publication_item_id` BIGINT NOT NULL COMMENT '게시항목',
  `sequence` INT UNSIGNED NOT NULL COMMENT '공시내고정순번',
  `locator_ref` VARCHAR(512) NOT NULL COMMENT '버전별원문좌표',
  `locator_hash` BINARY(32) NOT NULL COMMENT '위치지문',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_21_01` (`publication_item_id`, `issue_id`, `sequence`, `locator_hash`),
  KEY `ix_21_01` (`issue_id`, `publication_item_id`),
  KEY `ix_21_02` (`corp_code`, `issue_id`),
  KEY `ix_21_03` (`corp_code`, `publication_item_id`),
  CONSTRAINT `ck_21_01` CHECK (`corp_code` REGEXP '^[0-9]{8}$'),
  CONSTRAINT `ck_21_02` CHECK (`sequence` > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='게시 항목별 복수 원문 근거';

-- 관계 설정 · 순환 참조는 초기 NULL에서 검증 후 연결한다.
ALTER TABLE `dart_report` ADD CONSTRAINT `fk_03_01` FOREIGN KEY (`corp_code`, `previous_report_id`, `previous_receipt_no`) REFERENCES `dart_report` (`corp_code`, `id`, `receipt_no`);
ALTER TABLE `dart_report` ADD CONSTRAINT `fk_03_02` FOREIGN KEY (`id`, `current_version_id`) REFERENCES `dart_document_version` (`report_id`, `id`);
ALTER TABLE `dart_document_version` ADD CONSTRAINT `fk_04_01` FOREIGN KEY (`corp_code`, `report_id`) REFERENCES `dart_report` (`corp_code`, `id`);
ALTER TABLE `dart_collection_item` ADD CONSTRAINT `fk_05_01` FOREIGN KEY (`batch_id`) REFERENCES `dart_collection_batch` (`id`);
ALTER TABLE `dart_collection_item` ADD CONSTRAINT `fk_05_02` FOREIGN KEY (`corp_code`, `version_id`) REFERENCES `dart_document_version` (`corp_code`, `id`);
ALTER TABLE `dart_refinement_task` ADD CONSTRAINT `fk_08_01` FOREIGN KEY (`corp_code`, `version_id`) REFERENCES `dart_document_version` (`corp_code`, `id`);
ALTER TABLE `dart_refinement_task` ADD CONSTRAINT `fk_08_02` FOREIGN KEY (`release_id`, `stage`) REFERENCES `dart_rule_release` (`id`, `stage`);
ALTER TABLE `dart_refinement_task` ADD CONSTRAINT `fk_08_03` FOREIGN KEY (`corp_code`, `version_id`, `input_result_id`, `input_stage`) REFERENCES `dart_refinement_result` (`corp_code`, `version_id`, `id`, `stage`);
ALTER TABLE `dart_refinement_attempt` ADD CONSTRAINT `fk_09_01` FOREIGN KEY (`task_id`, `stage`) REFERENCES `dart_refinement_task` (`id`, `stage`);
ALTER TABLE `dart_refinement_attempt` ADD CONSTRAINT `fk_09_02` FOREIGN KEY (`worker_id`, `stage`) REFERENCES `dart_worker_node` (`id`, `stage`);
ALTER TABLE `dart_refinement_attempt` ADD CONSTRAINT `fk_09_03` FOREIGN KEY (`task_id`, `resume_checkpoint_id`, `resume_point`) REFERENCES `dart_checkpoint` (`task_id`, `id`, `point`);
ALTER TABLE `dart_worker_receipt` ADD CONSTRAINT `fk_10_01` FOREIGN KEY (`worker_id`, `attempt_id`, `lease_epoch`) REFERENCES `dart_refinement_attempt` (`worker_id`, `id`, `lease_epoch`);
ALTER TABLE `dart_checkpoint` ADD CONSTRAINT `fk_11_01` FOREIGN KEY (`task_id`, `attempt_id`) REFERENCES `dart_refinement_attempt` (`task_id`, `id`);
ALTER TABLE `dart_checkpoint` ADD CONSTRAINT `fk_11_02` FOREIGN KEY (`task_id`, `input_hash`) REFERENCES `dart_refinement_task` (`id`, `input_hash`);
ALTER TABLE `dart_checkpoint` ADD CONSTRAINT `fk_11_03` FOREIGN KEY (`attempt_id`, `receipt_id`, `receipt_type`, `receipt_decision`) REFERENCES `dart_worker_receipt` (`attempt_id`, `id`, `message_type`, `decision`);
ALTER TABLE `dart_verification_attempt` ADD CONSTRAINT `fk_12_01` FOREIGN KEY (`task_id`, `attempt_id`, `checkpoint_id`, `point`) REFERENCES `dart_checkpoint` (`task_id`, `attempt_id`, `id`, `point`);
ALTER TABLE `dart_refinement_result` ADD CONSTRAINT `fk_13_01` FOREIGN KEY (`corp_code`, `version_id`, `task_id`, `stage`) REFERENCES `dart_refinement_task` (`corp_code`, `version_id`, `id`, `stage`);
ALTER TABLE `dart_refinement_result` ADD CONSTRAINT `fk_13_02` FOREIGN KEY (`task_id`, `attempt_id`) REFERENCES `dart_refinement_attempt` (`task_id`, `id`);
ALTER TABLE `dart_refinement_result` ADD CONSTRAINT `fk_13_03` FOREIGN KEY (`task_id`, `attempt_id`, `verification_id`, `verification_state`) REFERENCES `dart_verification_attempt` (`task_id`, `attempt_id`, `id`, `state`);
ALTER TABLE `dart_recovery_event` ADD CONSTRAINT `fk_14_01` FOREIGN KEY (`task_id`) REFERENCES `dart_refinement_task` (`id`);
ALTER TABLE `dart_recovery_event` ADD CONSTRAINT `fk_14_02` FOREIGN KEY (`worker_id`) REFERENCES `dart_worker_node` (`id`);
ALTER TABLE `dart_recovery_event` ADD CONSTRAINT `fk_14_03` FOREIGN KEY (`task_id`, `attempt_id`) REFERENCES `dart_refinement_attempt` (`task_id`, `id`);
ALTER TABLE `dart_recovery_event` ADD CONSTRAINT `fk_14_04` FOREIGN KEY (`attempt_id`, `receipt_id`) REFERENCES `dart_worker_receipt` (`attempt_id`, `id`);
ALTER TABLE `dart_recovery_event` ADD CONSTRAINT `fk_14_05` FOREIGN KEY (`task_id`, `attempt_id`, `checkpoint_id`) REFERENCES `dart_checkpoint` (`task_id`, `attempt_id`, `id`);
ALTER TABLE `dart_recovery_event` ADD CONSTRAINT `fk_14_06` FOREIGN KEY (`task_id`, `attempt_id`, `checkpoint_id`, `verification_id`) REFERENCES `dart_verification_attempt` (`task_id`, `attempt_id`, `checkpoint_id`, `id`);
ALTER TABLE `dart_recovery_event` ADD CONSTRAINT `fk_14_07` FOREIGN KEY (`task_id`, `attempt_id`, `result_id`) REFERENCES `dart_refinement_result` (`task_id`, `attempt_id`, `id`);
ALTER TABLE `dart_recovery_event` ADD CONSTRAINT `fk_14_08` FOREIGN KEY (`cause_event_id`) REFERENCES `dart_recovery_event` (`id`);
ALTER TABLE `dart_rule_proposal` ADD CONSTRAINT `fk_15_01` FOREIGN KEY (`attempt_id`, `stage`) REFERENCES `dart_refinement_attempt` (`id`, `stage`);
ALTER TABLE `dart_rule_release_item` ADD CONSTRAINT `fk_16_01` FOREIGN KEY (`release_id`, `stage`) REFERENCES `dart_rule_release` (`id`, `stage`);
ALTER TABLE `dart_rule_release_item` ADD CONSTRAINT `fk_16_02` FOREIGN KEY (`proposal_id`, `stage`) REFERENCES `dart_rule_proposal` (`id`, `stage`);
ALTER TABLE `dart_publication_head` ADD CONSTRAINT `fk_18_01` FOREIGN KEY (`corp_code`, `publication_id`) REFERENCES `dart_publication` (`corp_code`, `id`);
ALTER TABLE `dart_publication_item` ADD CONSTRAINT `fk_19_01` FOREIGN KEY (`corp_code`, `publication_id`) REFERENCES `dart_publication` (`corp_code`, `id`);
ALTER TABLE `dart_publication_item` ADD CONSTRAINT `fk_19_02` FOREIGN KEY (`corp_code`, `result_id`) REFERENCES `dart_refinement_result` (`corp_code`, `id`);
ALTER TABLE `dart_issue_evidence` ADD CONSTRAINT `fk_21_01` FOREIGN KEY (`corp_code`, `issue_id`) REFERENCES `dart_issue` (`corp_code`, `id`);
ALTER TABLE `dart_issue_evidence` ADD CONSTRAINT `fk_21_02` FOREIGN KEY (`corp_code`, `publication_item_id`) REFERENCES `dart_publication_item` (`corp_code`, `id`);
