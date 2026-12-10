-- Rideau Canal Skateway - Stream Analytics Query
-- Input:   iothub-input   (Azure IoT Hub, JSON)
-- Outputs: cosmos-output  (Cosmos DB: RideauCanalDB / SensorAggregations)
--          blob-output    (Blob Storage: historical-data)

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