// swift-tools-version: 6.2
import PackageDescription

let package = Package(
    name: "SeikaiStream",
    platforms: [.macOS(.v11), .iOS(.v15), .tvOS(.v15)],
    products: [.library(name: "SeikaiStream", targets: ["SeikaiStream"])],
    targets: [
        .binaryTarget(
            name: "CSeikaiStream",
            url: "https://github.com/Cufee/seikai-stream/releases/download/v0.2.0/CSeikaiStream.xcframework.zip",
            checksum: "3cd451c94fa305b5b81782d1527f5fdf4677ffcb260022eee449a51138dff824"
        ),
        .target(
            name: "SeikaiStream",
            dependencies: ["CSeikaiStream"],
            path: "native/apple",
            exclude: ["package.sh", "Smoke.swift", "avfoundation/test"],
            sources: ["SeikaiStream.swift", "avfoundation/SeikaiAVAsset.swift"]
        )
    ]
)
