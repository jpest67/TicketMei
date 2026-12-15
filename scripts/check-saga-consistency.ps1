param(
  [string]$Project = 'ticketmei-fase2',
  [string]$EventId = 'evt-103'
)
$ErrorActionPreference = 'Stop'

# Run after the load test, with no other purchases in progress.
# SQLite connections are read-only; no database or container is modified.
function Read-ServiceDatabase([string]$Service, [string]$Code) {
  $result = $Code | docker compose -p $Project exec -T $Service node --disable-warning=ExperimentalWarning -
  if ($LASTEXITCODE -ne 0) { throw "Could not read $Service database" }
  $parsed = ($result -join "`n") | ConvertFrom-Json
  # Windows PowerShell 5.1 emits JSON arrays as one pipeline object.
  # Emit individual rows so filtering and ID lookups work in both 5.1 and 7.
  foreach ($row in $parsed) { Write-Output $row }
}

$orders = @(Read-ServiceDatabase 'order' @'
const {DatabaseSync}=require('node:sqlite');
const db=new DatabaseSync('/app/data/orders.db',{readOnly:true});
console.log(JSON.stringify(db.prepare('SELECT id,event_id,quantity,total_amount,status FROM orders').all()));
db.close();
'@ | Where-Object { $_.event_id -eq $EventId })

$payments = @(Read-ServiceDatabase 'payment' @'
const {DatabaseSync}=require('node:sqlite');
const db=new DatabaseSync('/app/data/payments.db',{readOnly:true});
console.log(JSON.stringify(db.prepare('SELECT order_id,amount,status FROM payments').all()));
db.close();
'@)

$inventory = Read-ServiceDatabase 'inventory' @'
const {DatabaseSync}=require('node:sqlite');
const db=new DatabaseSync('/app/data/inventory.db',{readOnly:true});
console.log(JSON.stringify({stock:db.prepare('SELECT * FROM stock').all(),reservations:db.prepare('SELECT * FROM reservations').all()}));
db.close();
'@

$stock = @($inventory.stock | Where-Object { $_.event_id -eq $EventId })
$reservations = @($inventory.reservations | Where-Object { $_.event_id -eq $EventId })
$issues = [System.Collections.Generic.List[string]]::new()
$orderMap = @{}; $paymentMap = @{}; $reservationMap = @{}
foreach ($o in $orders) { $orderMap[$o.id] = $o }
foreach ($p in $payments) { $paymentMap[$p.order_id] = $p }
foreach ($r in $reservations) { $reservationMap[$r.order_id] = $r }
foreach ($o in $orders) {
  $p = $paymentMap[$o.id]; $r = $reservationMap[$o.id]
  if ($o.status -eq 'CONFIRMED') {
    if (!$p -or $p.status -ne 'SUCCESS' -or [math]::Abs($p.amount - $o.total_amount) -gt 0.001) { $issues.Add("Payment mismatch: $($o.id)") }
    if (!$r -or $r.status -ne 'RESERVED' -or $r.quantity -ne $o.quantity) { $issues.Add("Reservation mismatch: $($o.id)") }
  } elseif ($o.status -eq 'FAILED') {
    if ($p -and $p.status -eq 'SUCCESS') { $issues.Add("Failed order has successful payment: $($o.id)") }
    if ($r -and $r.status -eq 'RESERVED') { $issues.Add("Failed order still holds tickets: $($o.id)") }
  } else { $issues.Add("Unfinished order: $($o.id), $($o.status)") }
}
foreach ($r in $reservations) {
  if (!$orderMap.ContainsKey($r.order_id)) { $issues.Add("Reservation without order: $($r.order_id)") }
}
$confirmed = @($orders | Where-Object status -eq 'CONFIRMED').Count
$failed = @($orders | Where-Object status -eq 'FAILED').Count
$held = ($reservations | Where-Object status -eq 'RESERVED' | Measure-Object quantity -Sum).Sum
if ($orders.Count -ne 1000 -or $confirmed -ne 20 -or $failed -ne 980) { $issues.Add('Expected 1000 orders: 20 CONFIRMED and 980 FAILED') }
if ($stock.Count -ne 1) { $issues.Add('Expected one stock record') }
elseif ($stock[0].total_tickets -ne 20 -or $stock[0].available_tickets -ne 0 -or $held -ne 20) { $issues.Add('Stock and reservations do not match 20 allocated tickets') }
[pscustomobject]@{Event=$EventId; Orders=$orders.Count; Confirmed=$confirmed; Failed=$failed; ReservedTickets=$held; Inconsistencies=$issues.Count} | Format-List
if ($issues.Count) {
  $issues | Select-Object -First 10 | ForEach-Object { Write-Output $_ }
  if ($issues.Count -gt 10) { Write-Output "... $($issues.Count - 10) additional inconsistencies omitted." }
  throw 'Consistency verification FAILED'
}
Write-Output 'PASS: orders, corresponding payments, reservations and stock are consistent.'
