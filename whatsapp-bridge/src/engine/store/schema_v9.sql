-- Version 9 (plan-09 C4 retest, 2026-12-24). A step never changes after it shipped: add a version 10.

-- The phone's history marks every group notice "from me", and until now the core believed it, so the
-- group changes other people made read "You created this group", "You added …". Who made them wasn't
-- kept, so the notices whose words name who did it are marked "by unknown" and read "Someone …"
-- (UX-CHAT-68) until the history brings them again with the person. Kind 16 is a notice, chat kind 1
-- a group. The notices that name the person in their values (joins by link, leaving, pins, new
-- numbers) read right from those and aren't marked. Notices that came live have lower-case types.
UPDATE message SET details = json_set(details, '$.by', 'unknown')
WHERE kind = 16 AND sender_key = 0 AND json_valid(details)
  AND json_extract(details, '$.type') IN (
      'GROUP_CREATE', 'GROUP_CHANGE_SUBJECT', 'GROUP_CHANGE_DESCRIPTION', 'GROUP_CHANGE_ICON',
      'GROUP_CHANGE_INVITE_LINK', 'GROUP_CHANGE_RESTRICT', 'GROUP_CHANGE_ANNOUNCE', 'GROUP_PARTICIPANT_ADD',
      'GROUP_PARTICIPANT_REMOVE', 'GROUP_PARTICIPANT_PROMOTE', 'GROUP_PARTICIPANT_DEMOTE', 'CHANGE_EPHEMERAL_SETTING')
  AND chat_id IN (SELECT chat_id FROM chat WHERE kind = 1);

-- Calls are a chat's newest line now, as on the phone (C4 retest). The calls that rang before this
-- became the line where they are newer than the message the list showed.
UPDATE chat SET last_msg_id = n.msg_id, last_ts_ms = max(chat.last_ts_ms, n.ts_ms)
FROM (SELECT chat_id, msg_id, max(ts_ms) AS ts_ms FROM message
      WHERE kind = 16 AND deleted_for_me = 0 AND json_valid(details)
        AND lower(json_extract(details, '$.type')) GLOB 'call_*'
      GROUP BY chat_id) AS n
WHERE n.chat_id = chat.chat_id
  AND n.ts_ms > coalesce((SELECT m.ts_ms FROM message AS m WHERE m.msg_id = chat.last_msg_id), 0);