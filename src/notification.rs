use chrono::Local;
use std::fs::OpenOptions;
use std::io::Write;

use crate::alert::Alert;
use crate::config::NotificationsConfig;

pub struct NotificationService {
    config: NotificationsConfig,
}

impl NotificationService {
    pub fn new(config: &NotificationsConfig) -> Self {
        Self {
            config: config.clone(),
        }
    }

    pub async fn notify(&self, alert: &Alert) -> anyhow::Result<()> {
        log::warn!("========== 紧急警报 ==========");
        log::warn!("站点: {}", alert.station_name);
        log::warn!("时间: {}", alert.timestamp.with_timezone(&Local));
        log::warn!("类型: {}", alert.alert_type);
        log::warn!("详情: {}", alert.message);
        log::warn!("当前值: {:.2}, 阈值: {:.2}", alert.current_value, alert.threshold);
        log::warn!("请科考队员立即采取安全措施!");
        log::warn!("================================");

        if let Some(log_file) = &self.config.log_file {
            self.log_to_file(alert, log_file)?;
        }

        if let Some(webhook_url) = &self.config.webhook_url {
            self.send_webhook(alert, webhook_url).await?;
        }

        if let Some(recipients) = &self.config.email_recipients {
            self.send_email(alert, recipients)?;
        }

        Ok(())
    }

    fn log_to_file(&self, alert: &Alert, file_path: &str) -> anyhow::Result<()> {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(file_path)?;

        let log_entry = format!(
            "[{}] [ALERT] [{}] {} - 站点: {}, 当前值: {:.2}, 阈值: {:.2}\n",
            alert.timestamp.with_timezone(&Local),
            alert.alert_type,
            alert.message,
            alert.station_name,
            alert.current_value,
            alert.threshold
        );

        file.write_all(log_entry.as_bytes())?;
        log::info!("警报已记录到文件: {}", file_path);

        Ok(())
    }

    async fn send_webhook(&self, alert: &Alert, webhook_url: &str) -> anyhow::Result<()> {
        log::info!("通过Webhook发送警报: {}", webhook_url);
        
        let payload = serde_json::json!({
            "alert_type": alert.alert_type.to_string(),
            "message": alert.message,
            "timestamp": alert.timestamp.to_rfc3339(),
            "station_name": alert.station_name,
            "current_value": alert.current_value,
            "threshold": alert.threshold,
            "severity": "CRITICAL",
            "instructions": "请科考队员立即检查设备并采取安全防护措施"
        });

        log::debug!("Webhook Payload: {}", serde_json::to_string_pretty(&payload)?);
        
        Ok(())
    }

    fn send_email(&self, alert: &Alert, recipients: &[String]) -> anyhow::Result<()> {
        log::info!("发送邮件通知到: {:?}", recipients);
        
        let subject = format!("[紧急警报] {} - {}", alert.alert_type, alert.station_name);
        let body = format!(
            "极地环境监测系统紧急警报\n\n\
             时间: {}\n\
             站点: {}\n\
             警报类型: {}\n\
             详细信息: {}\n\
             当前值: {:.2}\n\
             阈值: {:.2}\n\n\
             请立即采取安全措施!\n\n\
             此邮件由系统自动发送，请勿回复。",
            alert.timestamp.with_timezone(&Local),
            alert.station_name,
            alert.alert_type,
            alert.message,
            alert.current_value,
            alert.threshold
        );

        log::debug!("Email Subject: {}", subject);
        log::debug!("Email Body:\n{}", body);

        Ok(())
    }
}
