CREATE TABLE `tables` (
	`table_name` text PRIMARY KEY,
	`schema_json` text NOT NULL,
	`created_at` text DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')) NOT NULL
);
