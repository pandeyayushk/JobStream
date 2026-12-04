package io.github.pandeyayushk.jobstream.executor;

import java.util.List;
import java.util.Objects;

/** Optional, non-secret prompt metadata for one payload value. */
public record JobInputField(
        String key,
        String label,
        JobInputType type,
        boolean required,
        String defaultValue,
        String description,
        List<String> choices
) {
    public JobInputField {
        if (key == null || key.isBlank()) throw new IllegalArgumentException("Input field key cannot be blank");
        if (label == null || label.isBlank()) throw new IllegalArgumentException("Input field label cannot be blank");
        Objects.requireNonNull(type, "Input field type cannot be null");
        description = description == null ? "" : description;
        choices = choices == null ? List.of() : List.copyOf(choices);
        if (type == JobInputType.CHOICE && choices.isEmpty()) {
            throw new IllegalArgumentException("Choice fields require at least one choice");
        }
        if (type != JobInputType.CHOICE && !choices.isEmpty()) {
            throw new IllegalArgumentException("Choices are only valid for CHOICE fields");
        }
        if (choices.stream().anyMatch(choice -> choice == null || choice.isBlank())) {
            throw new IllegalArgumentException("Choices cannot be blank");
        }
        if (type == JobInputType.CHOICE && defaultValue != null && !choices.contains(defaultValue)) {
            throw new IllegalArgumentException("Choice field default must be one of its choices");
        }
    }

    public JobInputField(String key, String label, JobInputType type, boolean required) {
        this(key, label, type, required, null, "", List.of());
    }

    public JobInputField(String key, String label, JobInputType type, boolean required,
                         String defaultValue, String description) {
        this(key, label, type, required, defaultValue, description, List.of());
    }

    public static JobInputField choice(String key, String label, boolean required,
                                       List<String> choices, String defaultValue, String description) {
        return new JobInputField(key, label, JobInputType.CHOICE, required,
                defaultValue, description, choices);
    }
}
