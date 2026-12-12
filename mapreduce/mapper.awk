BEGIN {
    FS = ","
    OFS = "\t"
}

NF >= 5 && $5 ~ /^[A-Z0-9][A-Z0-9]$/ {
    print $5, 1
}