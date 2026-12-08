package ip.q13;

import java.io.Serializable;

/**
 * 统一的更新事件。
 *
 * <p>op: '+' 插入 / '-' 删除；table: "CUSTOMER" 或 "ORDERS"。
 * 一条 ORDERS 删除事件必须携带完整的 o_custkey 与 o_comment，
 * 否则无法确定它原先被计入哪个客户的哪个桶。
 *
 * <p>字段全部 public 且有默认构造函数，满足 Flink POJO 序列化要求。
 */
public class UpdateEvent implements Serializable {

  /** 更新序号，来自日志第一列，用于检查点对齐。 */
  public long seq;

  /** "+" 或 "-"。 */
  public String op;

  /** "CUSTOMER" 或 "ORDERS"。 */
  public String table;

  /** CUSTOMER 用 c_custkey；ORDERS 用 o_custkey。 */
  public long custKey;

  /** ORDERS 的 o_orderkey；CUSTOMER 事件为 -1。 */
  public long orderKey;

  /** ORDERS 的 o_comment（用于 NOT LIKE '%special%requests%' 过滤）。 */
  public String comment;

  /** 进入管道的时间戳（毫秒），用于估算端到端延迟。 */
  public long ingestTs;
}
