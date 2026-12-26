-- Version 13 (plan-09 C5 retest 2, 2026-12-26). A step never changes after it shipped: add a version 14.

-- Someone's default timer for new chats (`DISAPPEARING_MODE`) is a chat's line when it has no message, as
-- on the phone (C5 retest 2: an archived chat of two with only that notice had no line and opened empty).
-- `batch::LINE_NOTICES` has it from now on; this gives it to the chats stored before.
UPDATE chat SET last_msg_id = (
    SELECT m.msg_id FROM message AS m WHERE m.chat_id = chat.chat_id AND m.kind = 16 AND m.deleted_for_me = 0
      AND json_extract(m.details, '$.type') = 'DISAPPEARING_MODE'
    ORDER BY m.ts_ms DESC, m.msg_id DESC LIMIT 1)
WHERE last_msg_id IS NULL;