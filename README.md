# Real-time Monitoring System for the Rideau Canal Skateway

An end-to-end IoT data streaming system on Microsoft Azure. Simulated sensors at three locations on the Rideau Canal Skateway send ice and weather readings to Azure IoT Hub. Azure Stream Analytics aggregates them in 5-minute windows and assigns a safety status, the results are stored in Azure Cosmos DB and archived in Azure Blob Storage, and a web dashboard on Azure App Service displays live conditions.

**Live dashboard:** https://rideau-dashboard-hali27-hbdue9fzbbexcaf6.canadacentral-01.azurewebsites.net

---

## 1. Student Information

| | |
|---|---|
| **Name** | Hanan Ali |
| **Student ID** | 041153451 |
| **Course** | CST8916 – Remote Data and Real-time Applications (Fall 2026) |

**Repositories**

| Repository | Purpose |
|---|---|
| [rideau-canal-monitoring](https://github.com/HananAli89/rideau-canal-monitoring) | Documentation, architecture, Stream Analytics query, screenshots (this repository) |
| [rideau-canal-sensor-simulation](https://github.com/HananAli89/rideau-canal-sensor-simulation) | Python IoT sensor simulator |
| [rideau-canal-dashboard](https://github.com/HananAli89/rideau-canal-dashboard) | Node.js web dashboard |

## 2. Scenario Overview

**Problem statement.** The Rideau Canal Skateway in Ottawa is one of the world's largest naturally frozen skating rinks, and its safety depends on ice and weather conditions that change throughout the day. The National Capital Commission (NCC) needs continuous, up-to-date information on ice thickness and surface conditions at key points along the canal to decide whether each section is safe for skaters.

**System objectives**

- Collect readings from sensors at **Dow's Lake**, **Fifth Avenue** and the **NAC** every 10 seconds
- Process the stream in real time, summarising each location every 5 minutes
- Classify each location as **Safe**, **Caution** or **Unsafe** using defined thresholds
- Store recent results for fast dashboard queries and archive all results for historical analysis
- Present live conditions, safety status and short-term trends on a web dashboard

## 3. System Architecture

![Architecture diagram](architecture/architecture-diagram-final.png)

### Data flow

1. **Sensors → IoT Hub.** The Python simulator connects as three IoT devices (`dows-lake`, `fifth-avenue`, `nac`) and sends one JSON reading per device every 10 seconds.
2. **IoT Hub → Stream Analytics.** The job reads the hub's built-in endpoint (input alias `iothub-input`, `service` policy). Windows follow the timestamp inside each reading (`TIMESTAMP BY`).
3. **Stream Analytics processing.** Readings are grouped by location in **5-minute tumbling windows**. For each window, the job calculates the required aggregations, builds the document ID and assigns the safety status.
4. **Stream Analytics → Cosmos DB and Blob Storage.** The same results are written to both outputs: `cosmos-output` (one document per location per window) and `blob-output` (line-separated JSON under `aggregations/{date}/{time}`).
5. **Cosmos DB → Dashboard.** The Node.js backend queries Cosmos DB through two API endpoints; the browser refreshes every 30 seconds.
6. **GitHub → App Service.** GitHub Actions deploys the dashboard on every push to `main`.

### Azure services used

| Service | Resource | Configuration |
|---|---|---|
| Resource group | `rg-rideau-canal` | Azure for Students subscription |
| Azure IoT Hub | `rideau-iothub-hali27` | Free (F1) tier, Canada Central, 3 devices, symmetric keys |
| Azure Stream Analytics | `rideau-asa-hali27` | Cloud, Standard V2, 1/3 streaming unit, Canada Central |
| Azure Cosmos DB for NoSQL | `rideau-cosmos-hali27` | Serverless, Sweden Central, `RideauCanalDB` / `SensorAggregations` |
| Azure Blob Storage | `rideaustoragehali27` | Standard, LRS, Canada Central, container `historical-data` |
| Azure App Service | `rideau-dashboard-hali27` | Linux, Node 22 LTS, Free (F1), Canada Central |

## 4. Implementation Overview

### IoT sensor simulation

Repository: [rideau-canal-sensor-simulation](https://github.com/HananAli89/rideau-canal-sensor-simulation)

A Python script using the Azure IoT Device SDK. Each location is a separate device with its own connection string, loaded from a `.env` file. Each location starts from different conditions, and a drift function moves values gradually between readings, giving realistic trends and allowing safety statuses to change over time. Messages are sent as valid JSON with a JSON content type. A `--dry-run` option prints readings without Azure.

Example reading:

```json
{"location": "Fifth Avenue", "timestamp": "2026-12-10T02:51:24.286854+00:00", "iceThickness": 27.78, "surfaceTemperature": -1.46, "snowAccumulation": 3.84, "externalTemperature": -6.31}
```

### Azure IoT Hub configuration

- Free tier (8,000 messages/day). The simulator sends about 1,080 messages per hour, well within the limit.
- Three devices registered with symmetric key authentication; each device's primary connection string is used by the simulator.
- Stream Analytics reads from the default `$Default` consumer group using the read-only `service` shared access policy rather than `iothubowner`.

### Stream Analytics job

- **Input:** `iothub-input` (IoT Hub, JSON, UTF-8)
- **Outputs:** `cosmos-output` (Cosmos DB, document ID field `id`) and `blob-output` (Blob Storage, path pattern `aggregations/{date}/{time}`, date `YYYY/MM/DD`, time `HH`, JSON line separated, minimum rows 1, maximum time 1 minute)
- **Query:** [`stream-analytics/query.sql`](stream-analytics/query.sql)

```sql
-- Step 1: aggregate each location's readings over 5-minute tumbling windows
WITH Aggregations AS (
    SELECT
        location,
        System.Timestamp() AS windowEnd,
        AVG(iceThickness)        AS avgIceThickness,
        MIN(iceThickness)        AS minIceThickness,
        MAX(iceThickness)        AS maxIceThickness,
        AVG(surfaceTemperature)  AS avgSurfaceTemperature,
        MIN(surfaceTemperature)  AS minSurfaceTemperature,
        MAX(surfaceTemperature)  AS maxSurfaceTemperature,
        MAX(snowAccumulation)    AS maxSnowAccumulation,
        AVG(externalTemperature) AS avgExternalTemperature,
        COUNT(*)                 AS readingCount
    FROM [iothub-input] TIMESTAMP BY [timestamp]
    GROUP BY location, TumblingWindow(minute, 5)
),

-- Step 2: build the document ID, round averages, and apply the safety rules
Results AS (
    SELECT
        CONCAT(location, '-', CAST(windowEnd AS nvarchar(max))) AS id,
        location,
        windowEnd,
        ROUND(avgIceThickness, 2)        AS avgIceThickness,
        minIceThickness,
        maxIceThickness,
        ROUND(avgSurfaceTemperature, 2)  AS avgSurfaceTemperature,
        minSurfaceTemperature,
        maxSurfaceTemperature,
        maxSnowAccumulation,
        ROUND(avgExternalTemperature, 2) AS avgExternalTemperature,
        readingCount,
        CASE
            WHEN avgIceThickness >= 30 AND avgSurfaceTemperature <= -2 THEN 'Safe'
            WHEN avgIceThickness >= 25 AND avgSurfaceTemperature <= 0  THEN 'Caution'
            ELSE 'Unsafe'
        END AS safetyStatus
    FROM Aggregations
)

-- Step 3: send the same results to both outputs
SELECT * INTO [cosmos-output] FROM Results
SELECT * INTO [blob-output]   FROM Results
```

**Design decisions**

- **Tumbling windows** are fixed-size and non-overlapping, so each reading is counted in exactly one 5-minute summary.
- **`TIMESTAMP BY [timestamp]`** makes windows follow the time each reading was generated rather than when IoT Hub received it.
- **Safety rules on window averages:** the `CASE` checks Safe first, then Caution, so a window meeting both is labelled Safe.
- **Two `WITH` steps and two `SELECT INTO` statements:** results are calculated once and sent to both outputs instead of repeating the query.

### Cosmos DB setup

- Database `RideauCanalDB`, container `SensorAggregations`, partition key `/location`
- Document ID `{location}-{timestamp}` (e.g. `Fifth Avenue-2026-12-10T03:30:00.0000000Z`), set by the query and mapped through the output's **Document id** field
- **Serverless** capacity mode: billed per request, which suits an intermittent student workload
- Partitioning by location matches the dashboard's main query (the latest document per location), so each query reads a single partition

### Blob Storage configuration

- Container `historical-data` (private access)
- Path pattern `aggregations/{date}/{time}`, which produces folders such as `aggregations/2026/12/11/01/`
- JSON, line separated: one complete document per line, three new lines per window

### Web dashboard

Repository: [rideau-canal-dashboard](https://github.com/HananAli89/rideau-canal-dashboard)

An Express backend using `@azure/cosmos`, with a static HTML/CSS/JavaScript frontend and Chart.js. Endpoints:

| Endpoint | Purpose |
|---|---|
| `GET /api/latest` | Latest window for each location and the overall status (worst across locations) |
| `GET /api/history?minutes=60` | Last hour of windows, grouped by location, for the charts |
| `GET /health` | Health check and data source |

The page shows a card per location, safety badges, the overall system status and two trend charts, and refreshes every 30 seconds. The visual style follows the dashboard I built for Assignment 2, with an ice-blue accent for this project.

### Azure App Service deployment

Linux web app on the Free F1 plan with the Node 22 LTS runtime. Cosmos DB settings are stored as App Service **environment variables**, never in the repository. Deployment is connected through the **Deployment Center** to GitHub using a user-assigned identity; Azure commits a GitHub Actions workflow that builds and deploys the app on each push to `main`.

## 5. Repository Links

- **Sensor simulation:** https://github.com/HananAli89/rideau-canal-sensor-simulation
- **Web dashboard:** https://github.com/HananAli89/rideau-canal-dashboard
- **Live dashboard:** https://rideau-dashboard-hali27-hbdue9fzbbexcaf6.canadacentral-01.azurewebsites.net

## 6. Video Demonstration

- **YouTube Video Demo:** [YouTube](https://youtu.be/L7B9xKZqZUU)

## 7. Setup Instructions

### Prerequisites

- Azure subscription (Azure for Students is sufficient)
- Python 3.10+ and Node.js 18+
- Git and a GitHub account

### High-level setup

1. Create resource group `rg-rideau-canal`.
2. Create the **IoT Hub** (Free tier) and register devices `dows-lake`, `fifth-avenue` and `nac`.
3. Create the **Cosmos DB** account (NoSQL, Serverless), database `RideauCanalDB` and container `SensorAggregations` with partition key `/location`.
4. Create the **Storage account** and a private container `historical-data`.
5. Create the **Stream Analytics job**, add the input and both outputs with the settings above, paste `stream-analytics/query.sql`, save and test it.
6. Configure and start the **sensor simulator** (see its README), then start the job with output start time **Now**.
7. Run the **dashboard** locally, then deploy it to **App Service** (see its README).

Detailed steps: [sensor simulation README](https://github.com/HananAli89/rideau-canal-sensor-simulation#readme) · [dashboard README](https://github.com/HananAli89/rideau-canal-dashboard#readme)

## 8. Results and Analysis

### Screenshots

| | |
|---|---|
| **1. IoT Hub with three registered devices** | ![IoT Hub devices](screenshots/01-iot-hub-devices.png) |
| **2. IoT Hub metrics: messages received** | ![IoT Hub metrics](screenshots/02-iot-hub-metrics.png) |
| **3. Stream Analytics query and test results** | ![Query](screenshots/03-stream-analytics-query.png) |
| **4. Stream Analytics job running** | ![Job running](screenshots/04-stream-analytics-running.png) |
| **5. Cosmos DB documents** | ![Cosmos DB](screenshots/05-cosmos-db-data.png) |
| **6. Blob Storage archive** | ![Blob Storage](screenshots/06-blob-storage-files.png) |
| **7. Dashboard running locally** | ![Local dashboard](screenshots/07-dashboard-local.png) |
| **8. Dashboard on Azure App Service** | ![Azure dashboard](screenshots/08-dashboard-azure.png) |

### Sample output

A Cosmos DB document for one 5-minute window:

```json
{
  "id": "Fifth Avenue-2026-12-10T03:30:00.0000000Z",
  "location": "Fifth Avenue",
  "windowEnd": "2026-12-10T03:30:00.0000000Z",
  "avgIceThickness": 27.01,
  "minIceThickness": 26.48,
  "maxIceThickness": 27.54,
  "avgSurfaceTemperature": -1.36,
  "minSurfaceTemperature": -1.99,
  "maxSurfaceTemperature": -0.94,
  "maxSnowAccumulation": 3.12,
  "avgExternalTemperature": -8.12,
  "readingCount": 21,
  "safetyStatus": "Caution"
}
```

### Data analysis

- **Different conditions per location.** Throughout both test runs, Dow's Lake stayed **Safe** (ice 30–34 cm, surface around −4 to −8 °C), NAC was mostly **Unsafe** (ice 23–25 cm, surface between about −3 °C and +0.6 °C), and Fifth Avenue sat close to the thresholds.
- **Status changes were detected.** On December 9 at the 23:45 window, NAC moved from **Caution** to **Unsafe** when its average ice dropped to 23.3 cm, below the 25 cm threshold, even though its surface temperature (−2.02 °C) would otherwise qualify. On December 10, Fifth Avenue moved from **Caution** to **Safe** around 21:15 when its average ice rose above 30 cm (30.41 cm) with a surface temperature of about −5 °C.
- **Overall status.** Because NAC was Unsafe for most of the run, the overall system status was usually Unsafe, which is the intended safety-first behaviour.
- **Aggregation ratio.** About 20 minutes into the second run, the job metrics showed 324 input events and 18 output events: three closed windows × three locations × two outputs. Roughly 90 raw readings per window are reduced to 3 results, which is what keeps the stored data small and easy to act on.

### System performance observations

- **Message rate:** IoT Hub showed a steady 16–18 device-to-cloud messages per minute, matching three devices every 10 seconds.
- **Reading counts:** full windows contained **27–29 readings** rather than exactly 30, because of small network and timing differences at window boundaries. The first window after starting the job was partial (**21–23 readings**) because the job started partway through it.
- **Latency:** new windows appeared in Cosmos DB and on the dashboard within about one minute of the window closing. The job's average watermark delay was under a minute.
- **Resource usage:** the job used about 2% CPU and 23% streaming-unit memory at 1/3 SU, so the smallest job size was more than enough for this load.
- **Cost:** Stream Analytics is the only component billed per hour while running, so it was stopped between sessions. IoT Hub and App Service used free tiers, and Cosmos DB (serverless) and Blob Storage cost fractions of a cent at this volume.

## 9. Challenges and Solutions

| Challenge | Solution |
|---|---|
| **Region restrictions.** The Azure for Students policy blocks East US, IoT Hub isn't offered in Sweden Central, and Cosmos DB had no capacity in Canada Central for my subscription. | Placed IoT Hub, Stream Analytics, Storage and App Service in Canada Central, and Cosmos DB in Sweden Central. Stream Analytics connects across regions, and the extra transfer at this volume is negligible. |
| **Invalid JSON from the lab code.** The course IoT lab sent `str(dictionary)`, which uses Python syntax rather than JSON. | Serialised messages with `json.dumps()` and set the JSON content type and UTF-8 encoding. |
| **Simulator stopped during the first run.** Opening another repository in the same VS Code window (`code -r`) closed the simulator's terminal, so data stopped after about seven minutes. | Restarted the simulator in its own window (`code -n`) and kept it separate from the dashboard terminal; confirmed in IoT Hub metrics that traffic was steady. |
| **Dashboard showed sample data with Cosmos configured.** The server had been started before `.env` was saved, so it fell back to sample mode. | Restarted the server; the startup line and `/health` now show which data source is in use. |
| **Malformed device connection strings.** Pasting the copied connection string after `SharedAccessKey=` in `.env` duplicated the host name. | Rewrote each line as the variable name followed by the full connection string pasted once. |
| **Keeping secrets out of GitHub.** | Device and Cosmos keys are stored in `.env` files excluded by `.gitignore`, with placeholder `.env.example` files committed; App Service reads Cosmos settings from environment variables. I ran `git status` before each commit to confirm only expected files were staged. |

## 10. AI Tools Disclosure

- **Tool:** Claude (claude.ai)
- **Purpose:** project planning, code generation, and debugging
- **Extent:**
  - **AI-assisted:** extending the course IoT lab's connection code into the three-device simulator (drift logic, JSON fix, dry-run mode); structuring the Stream Analytics query in the style of my Assignment 2 query; the dashboard backend and frontend, styled after my Assignment 2 dashboard.
  - **My own work:** provisioning and configuring every Azure resource (regions, tiers, inputs, outputs, app settings, GitHub deployment); running and testing the pipeline end to end and troubleshooting issues as they came up; the screenshots, the video and its narration; and reviewing, testing, writing and editing all code and documentation.

## 11. References

**Libraries**

- [azure-iot-device (Azure IoT Device SDK for Python)](https://pypi.org/project/azure-iot-device/)
- [python-dotenv](https://pypi.org/project/python-dotenv/)
- [Express](https://expressjs.com/)
- [@azure/cosmos (Azure Cosmos DB SDK for JavaScript)](https://www.npmjs.com/package/@azure/cosmos)
- [dotenv (Node.js)](https://www.npmjs.com/package/dotenv)
- [Chart.js documentation](https://www.chartjs.org/docs/latest/)

**Microsoft documentation**

- [What is Azure IoT Hub?](https://learn.microsoft.com/en-us/azure/iot-hub/iot-concepts-and-iot-hub)
- [Stream Analytics windowing functions](https://learn.microsoft.com/en-us/azure/stream-analytics/stream-analytics-window-functions)
- [Tumbling Window (Stream Analytics query language)](https://learn.microsoft.com/en-us/stream-analytics-query/tumbling-window-azure-stream-analytics)
- [TIMESTAMP BY (Stream Analytics query language)](https://learn.microsoft.com/en-us/stream-analytics-query/timestamp-by-azure-stream-analytics)
- [Azure Cosmos DB output from Azure Stream Analytics](https://learn.microsoft.com/en-us/azure/stream-analytics/azure-cosmos-db-output)
- [Blob storage and Azure Data Lake Gen2 output from Azure Stream Analytics](https://learn.microsoft.com/en-us/azure/stream-analytics/blob-storage-azure-data-lake-gen2-output)
- [Deploy to Azure App Service by using GitHub Actions](https://learn.microsoft.com/en-us/azure/app-service/deploy-github-actions)
