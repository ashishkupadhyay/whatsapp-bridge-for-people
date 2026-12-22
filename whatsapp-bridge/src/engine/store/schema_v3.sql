-- Version 3 (plan-09 stage C2 test). A step never changes after it shipped: add a version 4.

-- Messages the user sent to themselves from another device stayed at one tick; the phone shows them
-- read. New ones are stored read (`ingest::arrival`).
UPDATE message SET ack = 3
WHERE ack IN (1, 2) AND sender_key = 0 AND chat_id IN (SELECT chat_id FROM chat WHERE person_id = 0);
