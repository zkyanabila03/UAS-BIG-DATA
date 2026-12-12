BEGIN {
    FS = "\t"
    OFS = "\t"
}

{
    total[$1] += $2
}

END {
    for (airline in total) {
        print airline, total[airline]
    }
}