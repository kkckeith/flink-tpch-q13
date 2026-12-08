-- Q13 benchmark query (run at each checkpoint on MySQL)
SELECT c_count, COUNT(*) AS custdist
FROM (
  SELECT c_custkey, COUNT(o_orderkey) AS c_count
  FROM CUSTOMER LEFT OUTER JOIN ORDERS
    ON c_custkey = o_custkey
   AND o_comment NOT LIKE '%special%requests%'
  GROUP BY c_custkey
) AS c_orders
GROUP BY c_count
ORDER BY custdist DESC, c_count DESC;
