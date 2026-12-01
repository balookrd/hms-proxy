package io.github.mmalykhin.hmsproxy.config;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

public final class PropertyReader {
  private final Properties properties;
  private final Set<String> consumedKeys = new LinkedHashSet<>();

  public PropertyReader(Properties properties) {
    this.properties = properties;
  }

  public void markConsumed(String key) {
    if (key != null && properties.containsKey(key)) {
      consumedKeys.add(key);
    }
  }

  public void markPrefixConsumed(String prefix) {
    if (prefix != null) {
      for (String name : properties.stringPropertyNames()) {
        if (name.startsWith(prefix)) {
          consumedKeys.add(name);
        }
      }
    }
  }

  public Set<String> unconsumedKeys() {
    Set<String> unconsumed = new LinkedHashSet<>(properties.stringPropertyNames());
    unconsumed.removeAll(consumedKeys);
    return unconsumed;
  }

  public Set<String> consumedKeys() {
    return Set.copyOf(consumedKeys);
  }

  public Properties rawProperties() {
    return properties;
  }

  public String get(String key, String defaultValue) {
    markConsumed(key);
    return Objects.requireNonNullElse(trimToNull(properties.getProperty(key)), defaultValue);
  }

  public String getOrNull(String key) {
    markConsumed(key);
    return trimToNull(properties.getProperty(key));
  }

  public String require(String key) {
    markConsumed(key);
    String value = trimToNull(properties.getProperty(key));
    if (value == null) {
      throw new IllegalArgumentException("Missing required property: " + key);
    }
    return value;
  }

  public boolean has(String key) {
    markConsumed(key);
    return properties.containsKey(key);
  }

  public boolean hasPrefix(String prefix) {
    return properties.stringPropertyNames().stream().anyMatch(name -> name.startsWith(prefix));
  }

  /**
   * Accepts only {@code true} / {@code false} (case-insensitive). {@code Boolean.parseBoolean}
   * would map typos and other spellings such as {@code yes}, {@code on} or {@code 1} to
   * {@code false}, silently flipping security- and routing-relevant switches.
   */
  public boolean getBoolean(String key, boolean defaultValue) {
    Boolean parsed = getOptionalBoolean(key);
    return parsed != null ? parsed : defaultValue;
  }

  public Boolean getOptionalBoolean(String key) {
    markConsumed(key);
    String value = trimToNull(properties.getProperty(key));
    if (value == null) {
      return null;
    }
    if (value.equalsIgnoreCase("true")) {
      return Boolean.TRUE;
    }
    if (value.equalsIgnoreCase("false")) {
      return Boolean.FALSE;
    }
    throw new IllegalArgumentException(
        "Invalid boolean value for property " + key + ": " + value + ". Expected one of: true, false");
  }

  public int getInt(String key, int defaultValue) {
    markConsumed(key);
    String value = trimToNull(properties.getProperty(key));
    if (value == null) {
      return defaultValue;
    }
    try {
      return Integer.parseInt(value);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Invalid integer value for property " + key + ": " + value, e);
    }
  }

  public int getNonNegativeInt(String key, int defaultValue) {
    int value = getInt(key, defaultValue);
    if (value < 0) {
      throw new IllegalArgumentException(key + " must be >= 0, got: " + value);
    }
    return value;
  }

  public int getPositiveInt(String key, int defaultValue) {
    int value = getInt(key, defaultValue);
    if (value < 1) {
      throw new IllegalArgumentException(key + " must be >= 1, got: " + value);
    }
    return value;
  }

  public long getLong(String key, long defaultValue) {
    markConsumed(key);
    String value = trimToNull(properties.getProperty(key));
    if (value == null) {
      return defaultValue;
    }
    try {
      return Long.parseLong(value);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Invalid long value for property " + key + ": " + value, e);
    }
  }

  public long getNonNegativeLong(String key, long defaultValue) {
    long value = getLong(key, defaultValue);
    if (value < 0L) {
      throw new IllegalArgumentException(key + " must be >= 0, got: " + value);
    }
    return value;
  }

  public long getPositiveLong(String key, long defaultValue) {
    long value = getLong(key, defaultValue);
    if (value < 1L) {
      throw new IllegalArgumentException(key + " must be >= 1, got: " + value);
    }
    return value;
  }

  public double getDouble(String key, double defaultValue) {
    markConsumed(key);
    String value = trimToNull(properties.getProperty(key));
    if (value == null) {
      return defaultValue;
    }
    try {
      double parsed = Double.parseDouble(value);
      if (!Double.isFinite(parsed)) {
        throw new IllegalArgumentException(
            "Non-finite floating point value for property " + key + ": " + value);
      }
      return parsed;
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Invalid floating point value for property " + key + ": " + value, e);
    }
  }

  public double getPositiveDouble(String key, double defaultValue) {
    double value = getDouble(key, defaultValue);
    if (value <= 0.0d) {
      throw new IllegalArgumentException(key + " must be > 0, got: " + value);
    }
    return value;
  }

  public double getBoundedDouble(String key, double defaultValue, double minExclusive, double maxInclusive) {
    double value = getDouble(key, defaultValue);
    if (value <= minExclusive || value > maxInclusive) {
      throw new IllegalArgumentException(
          key + " must be > " + minExclusive + " and <= " + maxInclusive + ", got: " + value);
    }
    return value;
  }

  /** Returns all property-name suffixes under {@code prefix}, sorted, mapped to their raw values. */
  public Map<String, String> collectPrefixed(String prefix) {
    markPrefixConsumed(prefix);
    return properties.stringPropertyNames().stream()
        .filter(name -> name.startsWith(prefix))
        .sorted()
        .collect(Collectors.toMap(
            name -> name.substring(prefix.length()),
            properties::getProperty,
            (left, right) -> right,
            LinkedHashMap::new));
  }

  /** Returns sorted, distinct scoped names (first dot-separated token) under {@code prefix}. */
  public List<String> scopedNames(String prefix) {
    return properties.stringPropertyNames().stream()
        .filter(name -> name.startsWith(prefix))
        .map(name -> extractScopedName(name, prefix))
        .filter(Objects::nonNull)
        .collect(Collectors.toCollection(LinkedHashSet::new))
        .stream()
        .sorted()
        .toList();
  }

  /** Returns sorted property names under {@code prefix} (full names, not stripped). */
  public List<String> namesWithPrefix(String prefix) {
    return properties.stringPropertyNames().stream()
        .filter(name -> name.startsWith(prefix))
        .sorted()
        .toList();
  }

  public String rawValue(String key) {
    markConsumed(key);
    return properties.getProperty(key);
  }

  public static String[] splitCsv(String value) {
    return Arrays.stream(value.split(","))
        .map(String::trim)
        .filter(token -> !token.isEmpty())
        .toArray(String[]::new);
  }

  public static String trimToNull(String value) {
    if (value == null) {
      return null;
    }
    String trimmed = value.trim();
    return trimmed.isEmpty() ? null : trimmed;
  }

  private static String extractScopedName(String propertyName, String prefix) {
    String suffix = propertyName.substring(prefix.length());
    int separatorIndex = suffix.lastIndexOf('.');
    if (separatorIndex <= 0) {
      return null;
    }
    return suffix.substring(0, separatorIndex);
  }
}
