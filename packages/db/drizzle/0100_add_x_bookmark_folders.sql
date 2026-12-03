CREATE TABLE `xBookmarkFolders` (
	`id` text PRIMARY KEY NOT NULL,
	`connectionId` text NOT NULL,
	`xFolderId` text NOT NULL,
	`name` text NOT NULL,
	`karakeepListId` text NOT NULL,
	`createdAt` integer NOT NULL,
	FOREIGN KEY (`connectionId`) REFERENCES `xConnections`(`id`) ON UPDATE no action ON DELETE cascade,
	FOREIGN KEY (`karakeepListId`) REFERENCES `bookmarkLists`(`id`) ON UPDATE no action ON DELETE cascade
);
--> statement-breakpoint
CREATE INDEX `xBookmarkFolders_connectionId_idx` ON `xBookmarkFolders` (`connectionId`);--> statement-breakpoint
CREATE UNIQUE INDEX `xBookmarkFolders_connectionId_xFolderId_unique` ON `xBookmarkFolders` (`connectionId`,`xFolderId`);