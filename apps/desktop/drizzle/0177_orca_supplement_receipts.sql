CREATE TABLE `orca_supplement_receipts` (
	`client_id` text PRIMARY KEY NOT NULL,
	`session_id` text NOT NULL,
	`binding_digest` text NOT NULL,
	`message_digest` text NOT NULL,
	`turn_id` text,
	`state` text NOT NULL,
	FOREIGN KEY (`session_id`) REFERENCES `sessions`(`id`) ON UPDATE no action ON DELETE cascade
);
