import type { Metadata } from "next";
import XConnectorSettings from "@/components/settings/XConnectorSettings";
import { useTranslation } from "@/lib/i18n/server";

export async function generateMetadata(): Promise<Metadata> {
  // oxlint-disable-next-line rules-of-hooks
  const { t } = await useTranslation();
  return {
    title: `${t("settings.x_connector.nav")} | Karakeep`,
  };
}

export default function XConnectorSettingsPage() {
  return <XConnectorSettings />;
}
