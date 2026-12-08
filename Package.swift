// swift-tools-version: 6.0
import PackageDescription

let package = Package(
    name: "Breeze",
    platforms: [
        .iOS(.v15),
    ],
    products: [
        .library(name: "Breeze", targets: ["Breeze"]),
    ],
    targets: [
        .target(name: "Breeze"),
        .testTarget(name: "BreezeTests", dependencies: ["Breeze"]),
    ],
    swiftLanguageModes: [.v6]
)
