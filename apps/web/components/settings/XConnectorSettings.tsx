"use client";

import { ActionButton } from "@/components/ui/action-button";
import { Button } from "@/components/ui/button";
import {
  Empty,
  EmptyContent,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from "@/components/ui/empty";
import { FullPageSpinner } from "@/components/ui/full-page-spinner";
import { toast } from "@/components/ui/sonner";
import {
  StackedLabel,
  stackedTable,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { useTranslation } from "@/lib/i18n/client";
import { cn } from "@/lib/utils";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { RefreshCw, Trash2, Twitter } from "lucide-react";

import { useTRPC } from "@karakeep/shared-react/trpc";
import { ZXConnection } from "@karakeep/shared/types/xConnector";

import ActionConfirmingDialog from "../ui/action-confirming-dialog";
import { SettingsPage, SettingsSection } from "./SettingsPage";

function ConnectButton() {
  const { t } = useTranslation();
  return (
    <Button asChild>
      <a href="/api/integrations/x/authorize">
        <Twitter className="size-4" />
        {t("settings.x_connector.connect")}
      </a>
    </Button>
  );
}

function ConnectionRow({ connection }: { connection: ZXConnection }) {
  const api = useTRPC();
  const { t } = useTranslation();
  const queryClient = useQueryClient();

  const { mutate: syncNow, isPending: isSyncing } = useMutation(
    api.xConnector.syncNow.mutationOptions({
      onSuccess: () => {
        toast({ description: t("settings.x_connector.sync_enqueued") });
        queryClient.invalidateQueries(api.xConnector.list.pathFilter());
      },
      onError: (e) => {
        toast({ variant: "destructive", description: e.message });
      },
    }),
  );

  const { mutate: disconnect, isPending: isDisconnecting } = useMutation(
    api.xConnector.disconnect.mutationOptions({
      onSuccess: () => {
        toast({ description: t("settings.x_connector.disconnected") });
        queryClient.invalidateQueries(api.xConnector.list.pathFilter());
      },
      onError: (e) => {
        toast({ variant: "destructive", description: e.message });
      },
    }),
  );

  const statusLabel = {
    success: t("settings.x_connector.status_success"),
    failure: t("settings.x_connector.status_failed"),
    pending: t("settings.x_connector.status_pending"),
  }[connection.lastSyncStatus ?? "pending"];

  return (
    <TableRow className={stackedTable.row}>
      <TableCell className={cn(stackedTable.primaryCell, "break-all")}>
        @{connection.handle}
      </TableCell>
      <TableCell className={stackedTable.cell}>
        <StackedLabel>{t("settings.x_connector.last_sync")}</StackedLabel>
        {connection.lastSyncedAt
          ? `${connection.lastSyncedAt.toLocaleString()} (${statusLabel})`
          : statusLabel}
      </TableCell>
      <TableCell className={stackedTable.actionsCell}>
        <div className="flex items-center gap-1">
          <ActionButton
            variant="outline"
            loading={isSyncing}
            onClick={() => syncNow({ connectionId: connection.id })}
            className="items-center"
          >
            <RefreshCw className="size-4" />
            {t("settings.x_connector.sync_now")}
          </ActionButton>
          <ActionConfirmingDialog
            title={t("settings.x_connector.disconnect")}
            description={t("settings.x_connector.disconnect_description", {
              handle: connection.handle,
            })}
            actionButton={() => (
              <ActionButton
                loading={isDisconnecting}
                variant="destructive"
                onClick={() => disconnect({ connectionId: connection.id })}
                className="items-center"
                type="button"
              >
                <Trash2 className="size-4" />
                {t("settings.x_connector.disconnect")}
              </ActionButton>
            )}
          >
            <Button variant="outline" className="items-center">
              <Trash2 className="size-4" />
              {t("settings.x_connector.disconnect")}
            </Button>
          </ActionConfirmingDialog>
        </div>
      </TableCell>
    </TableRow>
  );
}

export default function XConnectorSettings() {
  const api = useTRPC();
  const { t } = useTranslation();
  const { data: configStatus } = useQuery(
    api.xConnector.isConfigured.queryOptions(),
  );
  const { data: connections, isLoading } = useQuery(
    api.xConnector.list.queryOptions(undefined, {
      refetchInterval: (query) => {
        const data = query.state.data;
        return data?.connections.some((c) => c.lastSyncStatus === "pending")
          ? 3000
          : false;
      },
    }),
  );
  const isEmpty = connections?.connections.length === 0;

  return (
    <SettingsPage
      title={t("settings.x_connector.nav")}
      description={t("settings.x_connector.page_description")}
      action={isEmpty ? undefined : <ConnectButton />}
    >
      {configStatus && !configStatus.isConfigured && (
        <SettingsSection>
          <p className="text-sm text-muted-foreground">
            {t("settings.x_connector.not_configured")}
          </p>
        </SettingsSection>
      )}
      {isLoading && <FullPageSpinner />}
      {isEmpty && (
        <Empty className="border">
          <EmptyHeader>
            <EmptyMedia variant="icon">
              <Twitter />
            </EmptyMedia>
            <EmptyTitle>{t("settings.x_connector.not_connected")}</EmptyTitle>
            <EmptyDescription>
              {t("settings.x_connector.page_description")}
            </EmptyDescription>
          </EmptyHeader>
          <EmptyContent>{<ConnectButton />}</EmptyContent>
        </Empty>
      )}
      {connections && connections.connections.length > 0 && (
        <SettingsSection>
          <Table inCard className={cn(stackedTable.table, "sm:table-auto")}>
            <TableHeader className={stackedTable.header}>
              <TableRow>
                <TableHead>{t("settings.x_connector.account")}</TableHead>
                <TableHead>{t("settings.x_connector.last_sync")}</TableHead>
                <TableHead>
                  <span className="sr-only">{t("common.actions")}</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody className={stackedTable.body}>
              {connections.connections.map((connection) => (
                <ConnectionRow key={connection.id} connection={connection} />
              ))}
            </TableBody>
          </Table>
        </SettingsSection>
      )}
    </SettingsPage>
  );
}
