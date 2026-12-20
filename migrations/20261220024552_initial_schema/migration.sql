CREATE TABLE `assets` (
	`id` text PRIMARY KEY,
	`name` text NOT NULL,
	`size` integer NOT NULL,
	`type` text NOT NULL,
	`hash` text,
	`created_at` text DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')) NOT NULL
);
--> statement-breakpoint
CREATE TABLE `log_files` (
	`id` text PRIMARY KEY,
	`user_id` text NOT NULL,
	`asset_id` text NOT NULL,
	`group_id` text NOT NULL,
	`created_at` text DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')) NOT NULL,
	CONSTRAINT `fk_log_files_user_id_users_id_fk` FOREIGN KEY (`user_id`) REFERENCES `users`(`id`),
	CONSTRAINT `fk_log_files_asset_id_assets_id_fk` FOREIGN KEY (`asset_id`) REFERENCES `assets`(`id`),
	CONSTRAINT `fk_log_files_group_id_log_groups_id_fk` FOREIGN KEY (`group_id`) REFERENCES `log_groups`(`id`) ON DELETE CASCADE
);
--> statement-breakpoint
CREATE TABLE `log_groups` (
	`id` text PRIMARY KEY,
	`user_id` text NOT NULL,
	`name` text NOT NULL,
	`profile_name` text DEFAULT 'default',
	`created_at` text DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')) NOT NULL,
	CONSTRAINT `fk_log_groups_user_id_users_id_fk` FOREIGN KEY (`user_id`) REFERENCES `users`(`id`)
);
--> statement-breakpoint
CREATE TABLE `log_messages` (
	`id` text PRIMARY KEY,
	`group_id` text NOT NULL,
	`role` text NOT NULL,
	`content` text NOT NULL,
	`payload` text,
	`created_at` text DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')) NOT NULL,
	CONSTRAINT `fk_log_messages_group_id_log_groups_id_fk` FOREIGN KEY (`group_id`) REFERENCES `log_groups`(`id`) ON DELETE CASCADE
);
--> statement-breakpoint
CREATE TABLE `log_processes` (
	`id` text PRIMARY KEY,
	`group_id` text NOT NULL,
	`file_id` text,
	`status` text DEFAULT 'queued' NOT NULL,
	`classification` text,
	`result` text,
	`error` text,
	`created_at` text DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')) NOT NULL,
	`updated_at` text DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')) NOT NULL,
	CONSTRAINT `fk_log_processes_group_id_log_groups_id_fk` FOREIGN KEY (`group_id`) REFERENCES `log_groups`(`id`) ON DELETE CASCADE,
	CONSTRAINT `fk_log_processes_file_id_log_files_id_fk` FOREIGN KEY (`file_id`) REFERENCES `log_files`(`id`) ON DELETE SET NULL
);
--> statement-breakpoint
CREATE TABLE `log_reports` (
	`id` text PRIMARY KEY,
	`group_id` text NOT NULL,
	`content` text NOT NULL,
	`created_at` text DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')) NOT NULL,
	CONSTRAINT `fk_log_reports_group_id_log_groups_id_fk` FOREIGN KEY (`group_id`) REFERENCES `log_groups`(`id`) ON DELETE CASCADE
);
--> statement-breakpoint
CREATE TABLE `log_tables` (
	`id` text PRIMARY KEY,
	`group_id` text NOT NULL,
	`name` text NOT NULL,
	`table` text NOT NULL,
	`schema` text NOT NULL,
	`created_at` text DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')) NOT NULL,
	CONSTRAINT `fk_log_tables_group_id_log_groups_id_fk` FOREIGN KEY (`group_id`) REFERENCES `log_groups`(`id`) ON DELETE CASCADE
);
--> statement-breakpoint
CREATE TABLE `log_table_summaries` (
	`id` text PRIMARY KEY,
	`group_id` text NOT NULL,
	`table_name` text NOT NULL,
	`content` text NOT NULL,
	`created_at` text DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')) NOT NULL,
	CONSTRAINT `fk_log_table_summaries_group_id_log_groups_id_fk` FOREIGN KEY (`group_id`) REFERENCES `log_groups`(`id`) ON DELETE CASCADE
);
--> statement-breakpoint
CREATE TABLE `revoked_refresh_tokens` (
	`token_hash` text PRIMARY KEY,
	`expires_at` text
);
--> statement-breakpoint
CREATE TABLE `users` (
	`id` text PRIMARY KEY,
	`email` text NOT NULL,
	`password` text NOT NULL,
	`created_at` text DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')) NOT NULL
);
--> statement-breakpoint
CREATE INDEX `assets_hash_idx` ON `assets` (`hash`);--> statement-breakpoint
CREATE INDEX `log_files_group_id_idx` ON `log_files` (`group_id`);--> statement-breakpoint
CREATE INDEX `log_files_asset_id_idx` ON `log_files` (`asset_id`);--> statement-breakpoint
CREATE INDEX `log_files_user_id_idx` ON `log_files` (`user_id`);--> statement-breakpoint
CREATE INDEX `log_groups_user_id_idx` ON `log_groups` (`user_id`);--> statement-breakpoint
CREATE INDEX `log_messages_group_id_idx` ON `log_messages` (`group_id`);--> statement-breakpoint
CREATE INDEX `log_processes_group_id_idx` ON `log_processes` (`group_id`);--> statement-breakpoint
CREATE INDEX `log_processes_file_id_idx` ON `log_processes` (`file_id`);--> statement-breakpoint
CREATE INDEX `log_reports_group_id_idx` ON `log_reports` (`group_id`);--> statement-breakpoint
CREATE INDEX `log_tables_group_id_idx` ON `log_tables` (`group_id`);--> statement-breakpoint
CREATE UNIQUE INDEX `log_tables_table_idx` ON `log_tables` (`table`);--> statement-breakpoint
CREATE INDEX `log_table_summaries_group_id_idx` ON `log_table_summaries` (`group_id`,`table_name`);--> statement-breakpoint
CREATE INDEX `revoked_refresh_tokens_expires_at_idx` ON `revoked_refresh_tokens` (`expires_at`);--> statement-breakpoint
CREATE UNIQUE INDEX `users_email_idx` ON `users` (`email`);