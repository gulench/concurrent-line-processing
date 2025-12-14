# README - Usage Spring

## Request

```bash
curl -sS 'localhost:8080/api/orders/process' \
  -H 'content-type: application/json' \
  -d '{
    "lines": [
        {
            "lineId": "01",
            "customerId": "ABC",
            "product": "P001",
            "quantity": 10
        },
        {
            "lineId": "02",
            "customerId": "ABC",
            "product": "P001",
            "quantity": 1
        }
    ]
}' \
| jq
```
