package com.example.flink.util;

/**
 * 密码加密使用范例
 * 
 * 本类演示如何在 Java 代码中使用密码加密功能
 */
public class EncryptionExample {

    public static void main(String[] args) {
        System.out.println("========== 密码加密使用范例 ==========\n");

        // ========== 范例 1: 基础加密/解密 ==========
        System.out.println("【范例 1】基础加密和解密");
        basicEncryptionExample();

        // ========== 范例 2: 使用环境变量密钥 ==========
        System.out.println("\n【范例 2】使用环境变量作为加密密钥");
        environmentVariableExample();

        // ========== 范例 3: 批量加密多个密码 ==========
        System.out.println("\n【范例 3】批量加密多个密码");
        batchEncryptionExample();

        // ========== 范例 4: 配置文件生成 ==========
        System.out.println("\n【范例 4】生成配置文件格式的加密密码");
        configFileExample();

        // ========== 范例 5: 验证加密结果 ==========
        System.out.println("\n【范例 5】验证加密和解密的一致性");
        verifyEncryptionExample();

        System.out.println("\n========== 范例执行完成 ==========");
    }

    /**
     * 范例 1: 基础加密和解密
     */
    private static void basicEncryptionExample() {
        // 定义加密密钥（实际项目中应从环境变量或安全配置中心获取）
        String encryptionKey = "mySecretKey123";
        
        // 要加密的明文密码
        String plainPassword = "MyP@ssw0rd!2024";
        
        try {
            // 加密
            String encrypted = EncryptionTool.encrypt(plainPassword, encryptionKey);
            System.out.println("  明文密码: " + plainPassword);
            System.out.println("  加密结果: " + encrypted);
            
            // 解密验证
            String decrypted = EncryptionTool.decrypt(encrypted, encryptionKey);
            System.out.println("  解密结果: " + decrypted);
            System.out.println("  验证结果: " + (plainPassword.equals(decrypted) ? "✓ 成功" : "✗ 失败"));
            
        } catch (Exception e) {
            System.err.println("  加密失败: " + e.getMessage());
        }
    }

    /**
     * 范例 2: 使用环境变量作为加密密钥
     */
    private static void environmentVariableExample() {
        // 检查环境变量
        String envKey = System.getenv("ENCRYPT_PASSWORD");
        
        if (envKey == null || envKey.isEmpty()) {
            System.out.println("  提示: 环境变量 ENCRYPT_PASSWORD 未设置，使用默认密钥");
            envKey = "defaultPassword";
        } else {
            System.out.println("  使用环境变量 ENCRYPT_PASSWORD 作为加密密钥");
        }
        
        String plainPassword = "db_password_123";
        
        try {
            String encrypted = EncryptionTool.encrypt(plainPassword, envKey);
            System.out.println("  明文: " + plainPassword);
            System.out.println("  密文: " + encrypted);
            System.out.println("  提示: 请将密文设置到配置文件中");
            
        } catch (Exception e) {
            System.err.println("  加密失败: " + e.getMessage());
        }
    }

    /**
     * 范例 3: 批量加密多个密码
     */
    private static void batchEncryptionExample() {
        String encryptionKey = "mySecretKey123";
        
        // 模拟多个数据库密码
        String[] passwords = {
            "source_db_pass_1",
            "sink_db_pass_2",
            "backup_db_pass_3"
        };
        
        System.out.println("  批量加密 " + passwords.length + " 个密码:");
        
        for (int i = 0; i < passwords.length; i++) {
            try {
                String encrypted = EncryptionTool.encrypt(passwords[i], encryptionKey);
                System.out.println("    [" + (i + 1) + "] " + passwords[i] + " -> " + encrypted);
            } catch (Exception e) {
                System.err.println("    [" + (i + 1) + "] 加密失败: " + e.getMessage());
            }
        }
    }

    /**
     * 范例 4: 生成配置文件格式的加密密码
     */
    private static void configFileExample() {
        String encryptionKey = "mySecretKey123";
        
        // 源数据库密码
        String sourcePassword = "source_mysql_pass";
        // 目标数据库密码
        String sinkPassword = "target_mysql_pass";
        
        try {
            String sourceEncrypted = EncryptionTool.encrypt(sourcePassword, encryptionKey);
            String sinkEncrypted = EncryptionTool.encrypt(sinkPassword, encryptionKey);
            
            System.out.println("  生成的配置内容:");
            System.out.println("  ------------------------------");
            System.out.println("  # Source Database");
            System.out.println("  source.username=root");
            System.out.println("  source.password=" + sourceEncrypted);
            System.out.println("");
            System.out.println("  # Sink Database");
            System.out.println("  sink.username=root");
            System.out.println("  sink.password=" + sinkEncrypted);
            System.out.println("  ------------------------------");
            
        } catch (Exception e) {
            System.err.println("  加密失败: " + e.getMessage());
        }
    }

    /**
     * 范例 5: 验证加密和解密的一致性
     */
    private static void verifyEncryptionExample() {
        String encryptionKey = "mySecretKey123";
        String originalPassword = "Test@Password123!";
        
        try {
            // 加密
            String encrypted = EncryptionTool.encrypt(originalPassword, encryptionKey);
            
            // 解密
            String decrypted = EncryptionTool.decrypt(encrypted, encryptionKey);
            
            // 验证
            boolean isMatch = originalPassword.equals(decrypted);
            
            System.out.println("  原始密码: " + originalPassword);
            System.out.println("  加密结果: " + encrypted);
            System.out.println("  解密结果: " + decrypted);
            System.out.println("  一致性检查: " + (isMatch ? "✓ 通过" : "✗ 失败"));
            
            // 测试错误密钥解密
            System.out.println("\n  测试错误密钥解密:");
            try {
                String wrongDecrypted = EncryptionTool.decrypt(encrypted, "wrongKey");
                System.out.println("  结果: 异常 - 应该解密失败但成功了");
            } catch (Exception e) {
                System.out.println("  结果: ✓ 正确 - 错误密钥无法解密 (" + e.getClass().getSimpleName() + ")");
            }
            
        } catch (Exception e) {
            System.err.println("  验证失败: " + e.getMessage());
        }
    }

    /**
     * 实用方法: 快速加密密码（可直接调用）
     * 
     * @param plainText 明文密码
     * @return 加密后的密文（ENC(...)格式）
     */
    public static String quickEncrypt(String plainText) {
        String key = System.getenv("ENCRYPT_PASSWORD");
        if (key == null || key.isEmpty()) {
            key = "defaultPassword";
        }
        return EncryptionTool.encrypt(plainText, key);
    }

    /**
     * 实用方法: 快速解密密码（可直接调用）
     * 
     * @param encryptedText 密文（ENC(...)格式）
     * @return 解密后的明文
     */
    public static String quickDecrypt(String encryptedText) {
        String key = System.getenv("ENCRYPT_PASSWORD");
        if (key == null || key.isEmpty()) {
            key = "defaultPassword";
        }
        return EncryptionTool.decrypt(encryptedText, key);
    }
}
