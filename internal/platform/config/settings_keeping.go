// The settings of keeping and backing up data.
package config

var _ = settings("Keeping and backing up data", []setting{
	{"YAKU_HOT_DAYS", "Days of records kept before archiving, unless a company sets its own"},
	{"YAKU_HOT_MONTHS", "Retired: read as days (x 30) while YAKU_HOT_DAYS is unset"},
	{"YAKU_RETENTION_INTERVAL_SEC", "Seconds between archiving passes (default 3600)"},
	{"YAKU_RETENTION_SKIP_CHECKSUM", "true = archive on row count alone when checksum fails"},
	{"YAKU_BACKUP_ROOT", "Folder for backups (default ./backups)"},
	{"YAKU_BACKUP_INTERVAL_SEC", "Seconds between backups (default 86400, once a day)"},
	{"YAKU_BACKUP_KEEP", "Complete backups kept (default 7)"},
	{"YAKU_FTP_PROTOCOL", "Backup server: sftp, ftps (explicit TLS) or ftp (default sftp)"},
	{"YAKU_FTP_HOST", "Backup server for the daily backup; unset = no daily backup, no restore"},
	{"YAKU_FTP_PORT", "Backup server port (default 22 sftp, 21 ftp/ftps)"},
	{"YAKU_FTP_USER", "Backup server login"},
	{"YAKU_FTP_PASSWORD", "Backup server password (sftp: or the key file's pass phrase)"},
	{"YAKU_FTP_KEY_FILE", "SFTP private key file"},
	{"YAKU_FTP_BASE", "Folder on the backup server the days go under"},
	{"YAKU_FTP_HOST_KEY", "SFTP server key: ssh-keyscan line or SHA256: fingerprint"},
	{"YAKU_FTP_TLS_SKIP_VERIFY", "1 = FTPS without checking the server certificate (warned)"},
	{"YAKU_FTP_BACKUP_FORMAT", "dump, csv or both (default dump; a restore needs dump)"},
	{"YAKU_FTP_BACKUP_KINDS", "Record kinds sent, comma-separated (default all)"},
	{"YAKU_FTP_BACKUP_GRACE_MIN", "Minutes after midnight UTC before a day is sent (default 30)"},
	{"YAKU_FTP_BACKUP_CATCHUP_DAYS", "Days back a missed or failed day is still sent (default 7)"},
	{"YAKU_RESTORE_KEEP_HOURS", "Hours restored tables are kept (default 24)"},
})
