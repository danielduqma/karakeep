CREATE TABLE `xBookmarkImports` (
	`id` text PRIMARY KEY NOT NULL,
	`createdAt` integer NOT NULL,
	`entryId` text NOT NULL,
	`connectionId` text NOT NULL,
	`bookmarkId` text,
	`deletedAt` integer,
	FOREIGN KEY (`connectionId`) REFERENCES `xConnections`(`id`) ON UPDATE no action ON DELETE cascade,
	FOREIGN KEY (`bookmarkId`) REFERENCES `bookmarks`(`id`) ON UPDATE no action ON DELETE set null
);
--> statement-breakpoint
CREATE INDEX `xBookmarkImports_connectionIdIdx_idx` ON `xBookmarkImports` (`connectionId`);--> statement-breakpoint
CREATE INDEX `xBookmarkImports_entryIdIdx_idx` ON `xBookmarkImports` (`entryId`);--> statement-breakpoint
CREATE INDEX `xBookmarkImports_bookmarkId_idx` ON `xBookmarkImports` (`bookmarkId`);--> statement-breakpoint
CREATE UNIQUE INDEX `xBookmarkImports_connectionId_entryId_unique` ON `xBookmarkImports` (`connectionId`,`entryId`);--> statement-breakpoint
CREATE TABLE `xConnections` (
	`id` text PRIMARY KEY NOT NULL,
	`userId` text NOT NULL,
	`xUserId` text NOT NULL,
	`handle` text NOT NULL,
	`accessToken` text NOT NULL,
	`refreshToken` text NOT NULL,
	`accessTokenExpiresAt` integer NOT NULL,
	`scope` text NOT NULL,
	`enabled` integer DEFAULT true NOT NULL,
	`lastSyncedAt` integer,
	`lastSyncStatus` text DEFAULT 'pending',
	`createdAt` integer NOT NULL,
	FOREIGN KEY (`userId`) REFERENCES `user`(`id`) ON UPDATE no action ON DELETE cascade
);
--> statement-breakpoint
CREATE INDEX `xConnections_userId_idx` ON `xConnections` (`userId`);--> statement-breakpoint
CREATE UNIQUE INDEX `xConnections_userId_xUserId_unique` ON `xConnections` (`userId`,`xUserId`);