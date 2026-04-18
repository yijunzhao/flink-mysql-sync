package com.example.flink.util;

import com.example.flink.common.Constants;
import org.jasypt.encryption.pbe.StandardPBEStringEncryptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 密码加密工具
 */
public class PasswordEncryptor {
    private static final Logger LOG = LoggerFactory.getLogger(PasswordEncryptor.class);

    private final StandardPBEStringEncryptor encryptor;

    public PasswordEncryptor(String password) {
        this.encryptor = new StandardPBEStringEncryptor();
        this.encryptor.setPassword(password != null ? password : "defaultPassword");
        this.encryptor.setAlgorithm(Constants.DEFAULT_ENCRYPTION_ALGORITHM);
    }

    /**
     * 加密
     */
    public String encrypt(String plainText) {
        if (plainText == null || plainText.isEmpty()) {
            return plainText;
        }
        return Constants.ENCRYPTION_PREFIX + encryptor.encrypt(plainText) + Constants.ENCRYPTION_SUFFIX;
    }

    /**
     * 解密
     */
    public String decrypt(String encryptedText) {
        if (encryptedText == null || encryptedText.isEmpty()) {
            return encryptedText;
        }

        if (encryptedText.startsWith(Constants.ENCRYPTION_PREFIX) && encryptedText.endsWith(Constants.ENCRYPTION_SUFFIX)) {
            String encrypted = encryptedText.substring(
                    Constants.ENCRYPTION_PREFIX.length(),
                    encryptedText.length() - Constants.ENCRYPTION_SUFFIX.length()
            );
            try {
                return encryptor.decrypt(encrypted);
            } catch (Exception e) {
                LOG.error("Failed to decrypt password", e);
                return encryptedText;
            }
        }

        return encryptedText;
    }

    /**
     * 检查是否已加密
     */
    public boolean isEncrypted(String text) {
        return text != null &&
                text.startsWith(Constants.ENCRYPTION_PREFIX) &&
                text.endsWith(Constants.ENCRYPTION_SUFFIX);
    }
}
