SELECT MAX(value_1)
FROM (SELECT MIN(ResolutionDepth) AS value_1
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped
UNION ALL
SELECT MAX(value_1)
FROM (SELECT MAX(RefererRegionID) AS value_1
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped
UNION ALL
SELECT MAX(value_1)
FROM (SELECT MIN(EventTime) AS value_1
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped
UNION ALL
SELECT MAX(value_1)
FROM (SELECT MAX(ResolutionDepth) AS value_1
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped
UNION ALL
SELECT MAX(value_1)
FROM (SELECT MIN(RefererRegionID) AS value_1
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped
UNION ALL
SELECT MAX(value_1)
FROM (SELECT MAX(EventTime) AS value_1
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped
UNION ALL
SELECT MAX(value_1 + value_2)
FROM (SELECT MIN(ResolutionDepth) AS value_1, MAX(ResolutionDepth) AS value_2
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped
UNION ALL
SELECT MAX(value_1 + value_2)
FROM (SELECT MIN(RefererRegionID) AS value_1, MAX(RefererRegionID) AS value_2
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped
UNION ALL
SELECT MAX(value_1 + value_2)
FROM (SELECT MIN(EventTime) AS value_1, MAX(EventTime) AS value_2
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped
UNION ALL
SELECT MAX(value_1 + value_2 + value_3)
FROM (SELECT COUNT(*) AS value_1, MIN(ResolutionDepth) AS value_2,
             MAX(RefererRegionID) AS value_3
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped
UNION ALL
SELECT MAX(value_1 + value_2 + value_3)
FROM (SELECT MIN(EventTime) AS value_1, MAX(ResolutionDepth) AS value_2,
             MIN(RefererRegionID) AS value_3
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped
UNION ALL
SELECT MAX(value_1 + value_2 + value_3)
FROM (SELECT COUNT(*) AS value_1, MAX(EventTime) AS value_2,
             MIN(ResolutionDepth) AS value_3
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped
UNION ALL
SELECT MAX(value_1 + value_2 + value_3 + value_4)
FROM (SELECT MIN(ResolutionDepth) AS value_1, MAX(ResolutionDepth) AS value_2,
             MIN(RefererRegionID) AS value_3, MAX(RefererRegionID) AS value_4
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped
UNION ALL
SELECT MAX(value_1 + value_2 + value_3 + value_4)
FROM (SELECT COUNT(*) AS value_1, MAX(ResolutionDepth) AS value_2,
             MIN(EventTime) AS value_3, MAX(EventTime) AS value_4
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped
UNION ALL
SELECT MAX(value_1 + value_2 + value_3 + value_4 + value_5 + value_6)
FROM (SELECT MIN(ResolutionDepth) AS value_1, MAX(ResolutionDepth) AS value_2,
             MIN(RefererRegionID) AS value_3, MAX(RefererRegionID) AS value_4,
             MIN(EventTime) AS value_5, MAX(EventTime) AS value_6
      FROM (SELECT * FROM hits LIMIT 60000) AS sample
      GROUP BY CAST(TraficSourceID AS TINYINT), MobilePhoneModel) AS grouped;
