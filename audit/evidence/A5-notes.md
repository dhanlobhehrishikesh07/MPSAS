# A5 reading notes (level: reading)
F-010: initiator.py init_firebase() and sync_engine/firebase_client.py initialise firebase_admin with
serviceAccountKey.json and no databaseAuthVariableOverride. Firebase documents that an app started this way
reads and writes all data regardless of Security Rules: https://firebase.google.com/docs/database/admin/start
So every device holding the key can write any command or journal entry for any device. The comment in
command_center.py that calls Security Rules a second defence does not hold for this key.
Remote commands are limited to the names in system_actions.ACTIONS; no path to run arbitrary code from a
command was seen in icl_loader.py, initiator.py or the handlers.
Drive uses a separate user token with the drive.file scope (sync_engine/drive_client.py).
F-032: force_shutdown.execute() returns status "success" on every path that does not raise.
