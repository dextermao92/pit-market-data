# Account-wide cost guard. Expected spend is about 1 USD a month, so crossing the budget means something was
# created that should not exist, not that the backup grew.
resource "aws_budgets_budget" "monthly" {
  name         = "${var.project}-monthly"
  budget_type  = "COST"
  limit_amount = format("%.2f", var.monthly_budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  dynamic "notification" {
    for_each = length(var.alert_emails) > 0 ? {
      actual_80    = { type = "ACTUAL", threshold = 80 }
      forecast_100 = { type = "FORECASTED", threshold = 100 }
    } : {}

    content {
      notification_type          = notification.value.type
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value.threshold
      threshold_type             = "PERCENTAGE"
      subscriber_email_addresses = var.alert_emails
    }
  }
}
