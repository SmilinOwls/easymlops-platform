# Khôi phục secret và file ADLS

Tài khoản của bạn cần quyền ghi dữ liệu: *Key Vault Secrets Officer* cho secret, *Storage Blob Data Contributor* cho ADLS.

## Secret bị xóa (30 ngày)

```bash
KV=kv-easymlopsstudent8v9tw
az keyvault secret list-deleted --vault-name $KV --query "[].name" -o tsv
```

```bash
az keyvault secret recover --vault-name $KV --name <tên-secret>
```

Pod đọc secret khi khởi động, nên restart ứng dụng liên quan sau khi khôi phục.

## File hoặc thư mục bị xóa trên ADLS (14 ngày)

```bash
az storage fs list-deleted-path --account-name easymlopsstudent8v9tw -f validated-events --auth-mode login \
  --query "[].{path:name, id:deletionId, time:deletedTime}" -o table
```

```bash
az storage fs undelete-path --account-name easymlopsstudent8v9tw -f validated-events --auth-mode login \
  --deleted-path-name <path> --deletion-id <id>
```

Soft delete không cứu được file bị **ghi đè**. Container bị xóa cả thì khôi phục trong Azure Portal, mục *Containers → Show deleted containers*.
