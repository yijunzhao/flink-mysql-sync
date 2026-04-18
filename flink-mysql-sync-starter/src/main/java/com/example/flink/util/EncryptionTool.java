package com.example.flink.util;

import org.jasypt.encryption.pbe.StandardPBEStringEncryptor;

import java.io.Console;
import java.util.Scanner;

/**
 * 密码加密工具 - 用于命令行加密/解密
 * 
 * 使用方法:
 * 1. 加密: java EncryptionTool encrypt <明文密码> [加密密钥]
 * 2. 解密: java EncryptionTool decrypt <密文(ENC(...))> [加密密钥]
 * 3. 交互模式: java EncryptionTool interactive
 * 
 * 加密密钥优先级: 命令行参数 > 环境变量 ENCRYPT_PASSWORD > 输入提示
 */
public class EncryptionTool {

    private static final String DEFAULT_ALGORITHM = "PBEWithMD5AndDES";

    public static void main(String[] args) {
        if (args.length == 0) {
            printUsage();
            System.exit(1);
        }

        String operation = args[0].toLowerCase();

        switch (operation) {
            case "encrypt":
                handleEncrypt(args);
                break;
            case "decrypt":
                handleDecrypt(args);
                break;
            case "interactive":
            case "-i":
                runInteractiveMode();
                break;
            case "help":
            case "-h":
            case "--help":
                printUsage();
                break;
            default:
                System.err.println("未知操作: " + operation);
                printUsage();
                System.exit(1);
        }
    }

    /**
     * 处理加密操作
     */
    private static void handleEncrypt(String[] args) {
        if (args.length < 2) {
            System.err.println("错误: 缺少要加密的文本");
            System.out.println("用法: java EncryptionTool encrypt <明文> [密钥]");
            System.exit(1);
        }

        String plainText = args[1];
        String password = getPassword(args, 2);

        try {
            String encrypted = encrypt(plainText, password);
            System.out.println("\n========== 加密结果 ==========");
            System.out.println("明文: " + plainText);
            System.out.println("密文: " + encrypted);
            System.out.println("==============================\n");
            System.out.println("请将密文复制到配置文件中:");
            System.out.println("  source.password=" + encrypted);
            System.out.println("  或");
            System.out.println("  sink.password=" + encrypted);
        } catch (Exception e) {
            System.err.println("加密失败: " + e.getMessage());
            System.exit(1);
        }
    }

    /**
     * 处理解密操作
     */
    private static void handleDecrypt(String[] args) {
        if (args.length < 2) {
            System.err.println("错误: 缺少要解密的文本");
            System.out.println("用法: java EncryptionTool decrypt <密文(ENC(...))> [密钥]");
            System.exit(1);
        }

        String encryptedText = args[1];
        String password = getPassword(args, 2);

        try {
            String decrypted = decrypt(encryptedText, password);
            System.out.println("\n========== 解密结果 ==========");
            System.out.println("密文: " + encryptedText);
            System.out.println("明文: " + decrypted);
            System.out.println("==============================\n");
        } catch (Exception e) {
            System.err.println("解密失败: " + e.getMessage());
            System.exit(1);
        }
    }

    /**
     * 交互模式
     */
    private static void runInteractiveMode() {
        Scanner scanner = new Scanner(System.in);
        
        System.out.println("\n========== 密码加密工具 - 交互模式 ==========\n");
        
        // 获取加密密钥
        String password = readPassword(scanner, "请输入加密密钥 (直接回车使用环境变量 ENCRYPT_PASSWORD): ");
        if (password.isEmpty()) {
            password = System.getenv("ENCRYPT_PASSWORD");
            if (password == null || password.isEmpty()) {
                password = "defaultPassword";
                System.out.println("使用默认密钥: defaultPassword");
            } else {
                System.out.println("使用环境变量 ENCRYPT_PASSWORD");
            }
        }

        while (true) {
            System.out.println("\n请选择操作:");
            System.out.println("  1. 加密密码");
            System.out.println("  2. 解密密码");
            System.out.println("  3. 退出");
            System.out.print("\n输入选项 (1/2/3): ");
            
            String choice = scanner.nextLine().trim();
            
            switch (choice) {
                case "1":
                    System.out.print("请输入要加密的明文密码: ");
                    String plainText = scanner.nextLine();
                    if (!plainText.isEmpty()) {
                        try {
                            String encrypted = encrypt(plainText, password);
                            System.out.println("\n加密结果: " + encrypted);
                            System.out.println("配置文件写法: password=" + encrypted);
                        } catch (Exception e) {
                            System.err.println("加密失败: " + e.getMessage());
                        }
                    }
                    break;
                    
                case "2":
                    System.out.print("请输入要解密的密文 (格式: ENC(...)): ");
                    String encryptedText = scanner.nextLine();
                    if (!encryptedText.isEmpty()) {
                        try {
                            String decrypted = decrypt(encryptedText, password);
                            System.out.println("\n解密结果: " + decrypted);
                        } catch (Exception e) {
                            System.err.println("解密失败: " + e.getMessage());
                        }
                    }
                    break;
                    
                case "3":
                case "quit":
                case "exit":
                    System.out.println("\n再见!\n");
                    return;
                    
                default:
                    System.out.println("无效选项，请重新选择");
            }
        }
    }

    /**
     * 获取加密密钥
     */
    private static String getPassword(String[] args, int index) {
        // 优先从命令行参数获取
        if (args.length > index) {
            return args[index];
        }
        
        // 其次从环境变量获取
        String envPassword = System.getenv("ENCRYPT_PASSWORD");
        if (envPassword != null && !envPassword.isEmpty()) {
            return envPassword;
        }
        
        // 使用默认密钥
        return "defaultPassword";
    }

    /**
     * 安全读取密码（隐藏输入）
     */
    private static String readPassword(Scanner scanner, String prompt) {
        Console console = System.console();
        if (console != null) {
            char[] passwordArray = console.readPassword(prompt);
            return new String(passwordArray);
        } else {
            // 如果无法使用 Console（如在 IDE 中），使用普通输入
            System.out.print(prompt);
            return scanner.nextLine();
        }
    }

    /**
     * 加密文本
     */
    public static String encrypt(String plainText, String password) {
        if (plainText == null || plainText.isEmpty()) {
            throw new IllegalArgumentException("明文不能为空");
        }
        
        StandardPBEStringEncryptor encryptor = new StandardPBEStringEncryptor();
        encryptor.setPassword(password);
        encryptor.setAlgorithm(DEFAULT_ALGORITHM);
        
        return "ENC(" + encryptor.encrypt(plainText) + ")";
    }

    /**
     * 解密文本
     */
    public static String decrypt(String encryptedText, String password) {
        if (encryptedText == null || encryptedText.isEmpty()) {
            throw new IllegalArgumentException("密文不能为空");
        }
        
        // 去除 ENC(...) 包装
        String encrypted = encryptedText;
        if (encryptedText.startsWith("ENC(") && encryptedText.endsWith(")")) {
            encrypted = encryptedText.substring(4, encryptedText.length() - 1);
        }
        
        StandardPBEStringEncryptor encryptor = new StandardPBEStringEncryptor();
        encryptor.setPassword(password);
        encryptor.setAlgorithm(DEFAULT_ALGORITHM);
        
        return encryptor.decrypt(encrypted);
    }

    /**
     * 打印使用说明
     */
    private static void printUsage() {
        System.out.println("\n========== 密码加密工具 ==========\n");
        System.out.println("用法:");
        System.out.println("  java EncryptionTool <操作> [参数...]\n");
        System.out.println("操作:");
        System.out.println("  encrypt <明文> [密钥]     - 加密明文密码");
        System.out.println("  decrypt <密文> [密钥]     - 解密密文密码");
        System.out.println("  interactive, -i           - 交互模式");
        System.out.println("  help, -h, --help          - 显示帮助\n");
        System.out.println("示例:");
        System.out.println("  # 加密密码（使用环境变量 ENCRYPT_PASSWORD 作为密钥）");
        System.out.println("  java EncryptionTool encrypt mypassword");
        System.out.println("");
        System.out.println("  # 加密密码（指定密钥）");
        System.out.println("  java EncryptionTool encrypt mypassword mySecretKey");
        System.out.println("");
        System.out.println("  # 解密密码");
        System.out.println("  java EncryptionTool decrypt 'ENC(abc123...)' mySecretKey");
        System.out.println("");
        System.out.println("  # 交互模式");
        System.out.println("  java EncryptionTool interactive\n");
        System.out.println("注意:");
        System.out.println("  - 加密密钥优先级: 命令行参数 > 环境变量 ENCRYPT_PASSWORD > 默认密钥");
        System.out.println("  - 建议设置环境变量 ENCRYPT_PASSWORD 而不是在命令行中指定密钥");
        System.out.println("  - 密文格式: ENC(加密后的字符串)");
        System.out.println("\n==================================\n");
    }
}
