# Guía de despliegue (paso a paso)

Tiempo estimado: 1–2 horas la primera vez.

## 0. Lo que necesitas

- **Una cuenta de AWS tuya, no de AWS Academy.** El Learner Lab apaga todo cuando termina la sesión.
- **AWS CLI** configurado con un usuario con permisos de administrador. Revísalo con `aws sts get-caller-identity`.
- **Terraform 1.10 o más nuevo** (`terraform -version`).
- **Python 3.13** y **Git**.

## 1. Sube el código a GitHub

1. Crea un repo **público** en GitHub llamado `ecobici-realtime-pipeline`.
2. Antes del primer commit, dale formato al código de Terraform. El CI revisa el formato y falla si no está bien:
   ```bash
   cd infra && terraform fmt -recursive && cd ..
   ```
3. Corre los tests para confirmar que todo pasa:
   ```bash
   pip install -r requirements-dev.txt
   pytest --cov=src
   ```
4. Sube el código:
   ```bash
   git init && git add . && git commit -m "Initial commit: Ecobici real-time pipeline"
   git branch -M main
   git remote add origin https://github.com/NePA13/ecobici-realtime-pipeline.git
   git push -u origin main
   ```
   El primer workflow va a fallar en el paso de Terraform porque todavía no configuras AWS. Es normal.

## 2. Bootstrap: se hace una sola vez, desde tu compu

Este paso crea el bucket donde se guarda el estado de Terraform y el rol que va a usar GitHub Actions.

```bash
cd infra/bootstrap
cp terraform.tfvars.example terraform.tfvars   # revisa que el repo sea NePA13/ecobici-realtime-pipeline
terraform init
terraform apply
```

Al final te imprime dos valores. Cópialos, los vas a necesitar en el siguiente paso:
- `state_bucket`
- `github_role_arn`

> Si te sale un error de que el OIDC provider ya existe (pasa cuando ya lo creaste antes en tu cuenta), avísame y lo ajustamos.

## 3. Configura GitHub

En tu repo ve a **Settings → Secrets and variables → Actions → pestaña "Variables"** y crea estas 4 variables:

| Nombre | Valor |
|---|---|
| `AWS_ROLE_ARN` | el `github_role_arn` del paso 2 |
| `AWS_REGION` | `us-east-1` |
| `TF_STATE_BUCKET` | el `state_bucket` del paso 2 |
| `ALERT_EMAIL` | tu correo |

Son variables y no secretos, porque ninguno de esos valores es una contraseña. El acceso a AWS lo da el rol, no una llave.

## 4. Despliega

Ve a **Actions → CI/CD → Run workflow**, o simplemente haz otro push a `main`. El workflow:
1. Corre los tests.
2. Hace `terraform plan` y después `terraform apply`.
3. Hace un smoke test a `/health`.

Al terminar, en el log del paso "Apply" vas a ver `dashboard_url`, `api_url` y `cloudwatch_dashboard`.

**Opción B: desplegar desde tu compu** (útil para depurar):
```bash
cd infra
cp backend.hcl.example backend.hcl   # pon tu account id en el nombre del bucket
cp terraform.tfvars.example terraform.tfvars
terraform init -backend-config=backend.hcl
terraform apply
```

## 5. Después del primer deploy

1. **Confirma la suscripción de SNS.** AWS te manda un correo con el asunto "AWS Notification - Subscription Confirmation". Dale clic al link o no te van a llegar las alertas.
2. **Abre el `dashboard_url`.** La primera vez, CloudFront puede tardar entre 5 y 10 minutos en estar listo.
3. **Revisa que esté entrando data:**
   - En CloudWatch → Log groups → `/aws/lambda/ecobici-pipeline-producer`, cada minuto debe aparecer una línea con `StationsPolled`.
   - En el dashboard de CloudWatch (`cloudwatch_dashboard`) puedes ver las gráficas.

## 6. Costos (importante)

| Recurso | Costo aproximado |
|---|---|
| SQS, Lambda, DynamoDB, API Gateway, CloudFront, S3 | centavos o unos pocos dólares al mes, según cuántas estaciones cambien por minuto. No hay costo fijo. |

Todo lo que usa el proyecto está disponible en el plan gratuito de AWS, así que se descuenta de tus créditos.

- El **budget** te manda un correo si el pronóstico del mes pasa del 80% de $20 USD.
- **Para pausar** sin borrar nada: pon `pipeline_enabled = false` en tu tfvars (o cambia el default en `variables.tf`) y aplica. Así deja de leer el feed.
- **Para apagar todo:** `cd infra && terraform destroy`. Cuando lo quieras volver a mostrar, vuelves a correr el workflow.

## 7. Para el CV (después de 2–3 días corriendo)

1. Saca los números del dashboard de CloudWatch y llena la tabla **Results** del README:
   - Estaciones monitoreadas: `StationsPolled`.
   - Registros al día: la suma de `StationsChanged` en 24 h.
   - % de escrituras ahorradas: `1 - (StationsChanged / StationsPolled)`.
   - Latencia p95: `PipelineLatencyMs`.
   - Costo: AWS Billing.
2. Toma un screenshot del mapa y guárdalo como `docs/dashboard.png`.
3. Pon el link del dashboard en el README y en tu CV.

## 8. Lo que te van a preguntar en la entrevista

Asegúrate de poder explicar esto con tus palabras:
- **¿Por qué SQS FIFO y no Kinesis?** A este volumen, una cola FIFO da orden por estación (cada `MessageGroupId` es una estación), reintentos y DLQ sin costo fijo por hora. Kinesis conviene con mucho más volumen, con varios consumidores leyendo los mismos datos o cuando necesitas volver a leer datos viejos. Además, Kinesis no está en el plan gratuito de AWS.
- **¿Qué pasa si SQS entrega un mensaje dos veces?** No pasa nada: el productor pone un deduplication ID, las escrituras al historial son idempotentes (misma llave → mismo item) y la actualización de estado es condicional.
- **¿Qué pasa si un mensaje falla?** Con `ReportBatchItemFailures` regresa a la cola junto con los que venían después (para no romper el orden FIFO). Después de 3 intentos se va a la DLQ y suena una alarma.
- **¿Por qué solo mandas los cambios?** Para ahorrar mensajes y escrituras, que es donde está el costo. Explica el snapshot en S3.
- **¿Cómo escala?** Lambda procesa en paralelo distintos message groups (estaciones). Si hiciera falta mucho más volumen, ahí sí cambiaría a Kinesis.
- **¿Cómo controlas costos?** Solo mando cambios, Lambdas ARM, TTL en el historial, long polling en SQS, budget y alarmas.
- **¿Cómo despliegas sin guardar llaves de AWS en GitHub?** Con OIDC.
