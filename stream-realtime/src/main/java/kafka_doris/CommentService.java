package kafka_doris;

import user_draw.SensitiveWordDetector;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;

public class CommentService {
    private String url;
    private String user;
    private String password;
    private String driver;

    public CommentService(String url, String user, String password, String driver) {
        this.url = url;
        this.user = user;
        this.password = password;
        this.driver = driver;
        loadDriver();

        // 初始化敏感词检测器
        SensitiveWordDetector.init();
    }

    private void loadDriver() {
        try {
            Class.forName(driver);
            System.out.println("SQL Server JDBC驱动加载成功");
        } catch (ClassNotFoundException e) {
            System.err.println("加载SQL Server驱动失败: " + e.getMessage());
        }
    }

    /**
     * 获取用户的所有评论（包括非敏感评论）
     */
    public List<CommentRecord> getAllComments(String userId) {
        List<CommentRecord> allComments = new ArrayList<>();

        String sql = "SELECT ts, comment, order_id, product_name, product_class " +
                "FROM orders_portrait_stream " +
                "WHERE user_id = ? AND comment IS NOT NULL AND LTRIM(RTRIM(comment)) != '' " +
                "ORDER BY ts DESC";

        try (Connection conn = DriverManager.getConnection(url, user, password);
             PreparedStatement stmt = conn.prepareStatement(sql)) {

            stmt.setString(1, userId);
            ResultSet rs = stmt.executeQuery();

            while (rs.next()) {
                CommentRecord record = new CommentRecord();
                record.triggerTime = rs.getTimestamp("ts").toString();
                record.comment = rs.getString("comment");
                record.orderId = rs.getString("order_id");
                record.productName = rs.getString("product_name");
                record.productClass = rs.getString("product_class");

                // 检测敏感词
                if (SensitiveWordDetector.containsSensitiveWord(record.comment)) {
                    record.isSensitive = true;
                    record.triggerWord = SensitiveWordDetector.extractSensitiveWords(record.comment).get(0);
                } else {
                    record.isSensitive = false;
                    record.triggerWord = "";
                }

                allComments.add(record);
            }

        } catch (SQLException e) {
            System.err.println("查询用户评论失败: " + e.getMessage());
        }
        return allComments;
    }

    /**
     * 获取用户的订单信息（包括金额）- 修复版本
     */
    public List<OrderRecord> getUserOrders(String userId) {
        List<OrderRecord> orders = new ArrayList<>();

        // 修复SQL查询，确保包含total_amount字段
        String sql = "SELECT order_id, total_amount, ts, product_name, product_id " +
                "FROM orders_portrait_stream " +
                "WHERE user_id = ? AND order_id IS NOT NULL AND total_amount IS NOT NULL";

        try (Connection conn = DriverManager.getConnection(url, user, password);
             PreparedStatement stmt = conn.prepareStatement(sql)) {

            stmt.setString(1, userId);
            ResultSet rs = stmt.executeQuery();

            while (rs.next()) {
                OrderRecord record = new OrderRecord();
                record.orderId = rs.getString("order_id");
                record.totalAmount = rs.getDouble("total_amount");
                record.timestamp = rs.getTimestamp("ts").getTime();
                record.productName = rs.getString("product_name");
                record.productId = rs.getString("product_id");
                orders.add(record);

                System.out.println("   发现订单 - 订单ID: " + record.orderId +
                        ", 金额: " + record.totalAmount +
                        ", 商品: " + record.productName);
            }

            System.out.println("✅ 从SQL Server获取用户 " + userId + " 的订单: " + orders.size() + " 条");

        } catch (SQLException e) {
            System.err.println("❌ 查询用户订单失败: " + e.getMessage());
            e.printStackTrace();
        }
        return orders;
    }

    /**
     * 获取用户的所有订单（包括没有金额的订单）
     */
    public List<OrderRecord> getAllUserOrders(String userId) {
        List<OrderRecord> orders = new ArrayList<>();

        String sql = "SELECT order_id, total_amount, ts, product_name, product_id " +
                "FROM orders_portrait_stream " +
                "WHERE user_id = ? AND order_id IS NOT NULL";

        try (Connection conn = DriverManager.getConnection(url, user, password);
             PreparedStatement stmt = conn.prepareStatement(sql)) {

            stmt.setString(1, userId);
            ResultSet rs = stmt.executeQuery();

            while (rs.next()) {
                OrderRecord record = new OrderRecord();
                record.orderId = rs.getString("order_id");

                // 处理可能为空的金额
                double amount = rs.getDouble("total_amount");
                if (rs.wasNull()) {
                    record.totalAmount = 0.0;
                } else {
                    record.totalAmount = amount;
                }

                record.timestamp = rs.getTimestamp("ts").getTime();
                record.productName = rs.getString("product_name");
                record.productId = rs.getString("product_id");
                orders.add(record);
            }

            System.out.println("✅ 从SQL Server获取用户 " + userId + " 的所有订单: " + orders.size() + " 条");

        } catch (SQLException e) {
            System.err.println("❌ 查询用户所有订单失败: " + e.getMessage());
        }
        return orders;
    }

    public static class CommentRecord {
        public String triggerTime;
        public String triggerWord;
        public String orderId;
        public String productName;
        public String productClass;
        public String comment;
        public boolean isSensitive;
    }

    public static class OrderRecord {
        public String orderId;
        public double totalAmount;
        public long timestamp;
        public String productName;
        public String productId;
    }
}